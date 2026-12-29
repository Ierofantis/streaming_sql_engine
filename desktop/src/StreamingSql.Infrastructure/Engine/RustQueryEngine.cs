using System.Runtime.InteropServices;
using System.Text;
using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Domain.Querying;

namespace StreamingSql.Infrastructure.Engine;

/// <summary>
/// The engine of the streaming-sql-engine library, in Rust (sse_native.dll).
/// The first file is cut into ranges that are read on several cores at once;
/// every joined file is memory-mapped and found through an index of eight bytes
/// a row, so a file of a hundred million rows needs under a gigabyte of memory.
/// Rows arrive in the order of the first file.
/// </summary>
public sealed unsafe class RustQueryEngine : IQueryEngine
{
    private const string Library = "sse_native";
    private const int ErrorSize = 2048;

    public const string EngineName = "Rust engine";

    /// <summary>Whether the library is there to be loaded, in the version this adapter speaks.</summary>
    public static bool IsAvailable { get; } = Probe();

    private static bool Probe()
    {
        try
        {
            return ssq_version() == 2;
        }
        catch (Exception problem) when (problem is DllNotFoundException or EntryPointNotFoundException or BadImageFormatException)
        {
            return false;
        }
    }

    /// <summary>
    /// What the Rust engine cannot read and the built-in one can: a delimiter that
    /// is not one byte, and files that are not UTF-8 (UTF-16 with a byte order mark).
    /// </summary>
    public static bool Reads(IReadOnlyList<RowsLocation> tables)
    {
        Span<byte> start = stackalloc byte[2];
        foreach (var table in tables)
        {
            if (table.Delimiter > 0x7F) return false;
            try
            {
                using var file = new FileStream(table.Path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 16);
                if (file.Read(start) == 2 && ((start[0] == 0xFF && start[1] == 0xFE) || (start[0] == 0xFE && start[1] == 0xFF))) return false;
            }
            catch (IOException)
            {
                return false;                                 // let the other engine word the problem
            }
        }
        return true;
    }

    public EngineRun Execute(QueryPlan plan, IReadOnlyList<RowsLocation> tables, IRowSink sink, int cores, CancellationToken cancel)
    {
        var spec = Describe(plan, tables);
        // The flag the engine watches to stop; set from whatever thread cancels.
        var flag = (nint)NativeMemory.AllocZeroed(sizeof(int));
        var registration = cancel.Register(() => Marshal.WriteInt32(flag, 1));
        var error = stackalloc byte[ErrorSize];
        nint query = 0;
        try
        {
            SsqInfo info;
            fixed (byte* bytes = spec)
                query = ssq_open(bytes, (nuint)spec.Length, (uint)Math.Max(1, cores), (int*)flag, &info, error, ErrorSize);
            if (query == 0) throw Problem(error, cancel);

            var width = plan.Output.Count;
            long found = 0;
            SsqBatch batch;
            while (true)
            {
                var code = ssq_next(query, &batch, error, ErrorSize);
                if (code == 0) break;
                if (code == -2) throw new OperationCanceledException(cancel);
                if (code < 0) throw Problem(error, cancel);

                long start = 0, cell = 0;
                for (ulong at = 0; at < batch.Rows; at++)
                {
                    var row = new string?[width];
                    for (var column = 0; column < width; column++, cell++)
                    {
                        var end = (long)batch.Ends[cell];
                        if (batch.Kinds[cell] == 0) row[column] = Encoding.UTF8.GetString(batch.Bytes + start, (int)(end - start));
                        start = end;
                    }
                    sink.Write(row);
                    found++;
                }
            }
            return new EngineRun(found, EngineName, (int)info.Threads);
        }
        finally
        {
            if (query != 0) ssq_close(query);
            registration.Dispose();                           // waits for a cancel in flight before the flag goes
            NativeMemory.Free((void*)flag);
        }
    }

    private static Exception Problem(byte* error, CancellationToken cancel)
    {
        var message = Marshal.PtrToStringUTF8((nint)error) ?? "The run stopped.";
        return message == "cancelled" ? new OperationCanceledException(cancel) : new DomainException(message);
    }

    /// <summary>The plan as the block of bytes the library reads; see capi.rs in the library.</summary>
    private static byte[] Describe(QueryPlan plan, IReadOnlyList<RowsLocation> tables)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream);
        void Text(string text)
        {
            var bytes = Encoding.UTF8.GetBytes(text);
            writer.Write((uint)bytes.Length);
            writer.Write(bytes);
        }
        void Expression(Expr expr)
        {
            switch (expr)
            {
                case CellExpr cell:
                    writer.Write((byte)0); writer.Write((uint)cell.Table); writer.Write((uint)cell.Column);
                    break;
                case TextExpr text:
                    writer.Write((byte)1); Text(text.Value);
                    break;
                case NumberExpr number when number.Value == Math.Floor(number.Value) && Math.Abs(number.Value) < 1e15:
                    writer.Write((byte)2); Text(((long)number.Value).ToString(System.Globalization.CultureInfo.InvariantCulture));
                    break;
                case NumberExpr number:
                    writer.Write((byte)3); writer.Write(number.Value);
                    break;
                case CompareExpr compare:
                    writer.Write((byte)4);
                    writer.Write((byte)(compare.Op switch
                    {
                        CompareOp.Eq => 0, CompareOp.Ne => 1, CompareOp.Lt => 2, CompareOp.Gt => 3, CompareOp.Le => 4, _ => 5,
                    }));
                    Expression(compare.Left); Expression(compare.Right);
                    break;
                case AndExpr and:
                    writer.Write((byte)5); Expression(and.Left); Expression(and.Right);
                    break;
                case OrExpr or:
                    writer.Write((byte)6); Expression(or.Left); Expression(or.Right);
                    break;
                case NotExpr not:
                    writer.Write((byte)7); Expression(not.Inner);
                    break;
                case IsNullExpr { Column: CellExpr cell }:
                    writer.Write((byte)8); writer.Write((uint)cell.Table); writer.Write((uint)cell.Column);
                    break;
                case LikeExpr { Column: CellExpr cell } like:
                    writer.Write((byte)10); writer.Write((uint)cell.Table); writer.Write((uint)cell.Column); Text(like.Pattern);
                    break;
                case InExpr within:
                    writer.Write((byte)9); Expression(within.Needle);
                    writer.Write((uint)within.Options.Count);
                    foreach (var option in within.Options) Expression(option);
                    break;
                default:
                    throw new DomainException("This condition cannot be run by the Rust engine.");
            }
        }

        writer.Write((uint)tables.Count);
        for (var table = 0; table < tables.Count; table++)
        {
            Text(tables[table].Path);
            writer.Write((byte)tables[table].Delimiter);
            writer.Write(table == 0 ? -1 : plan.Joins[table - 1].RightColumn);
        }
        foreach (var join in plan.Joins)
        {
            writer.Write((uint)join.LeftTable); writer.Write((uint)join.LeftColumn); writer.Write((byte)(join.KeepUnmatched ? 1 : 0));
        }
        writer.Write((uint)plan.Filters.Sum(filters => filters.Count));
        for (var depth = 0; depth < plan.Filters.Count; depth++)
            foreach (var filter in plan.Filters[depth])
            {
                writer.Write((uint)depth);
                Expression(filter);
            }
        writer.Write((uint)plan.Output.Count);
        foreach (var output in plan.Output)
        {
            writer.Write((uint)output.Table); writer.Write((uint)output.Column);
        }
        writer.Flush();
        return stream.ToArray();
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SsqBatch
    {
        public ulong Rows;
        public ulong Cells;
        public byte* Bytes;
        public ulong BytesLength;
        public nuint* Ends;
        public byte* Kinds;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SsqInfo
    {
        public uint Threads;
        public ulong Ranges;
        public ulong IndexBytes;
    }

    [DllImport(Library)] private static extern uint ssq_version();
    [DllImport(Library)] private static extern nint ssq_open(byte* spec, nuint length, uint threads, int* cancel, SsqInfo* info, byte* error, nuint errorSize);
    [DllImport(Library)] private static extern int ssq_next(nint query, SsqBatch* batch, byte* error, nuint errorSize);
    [DllImport(Library)] private static extern void ssq_close(nint query);
}

/// <summary>
/// The Rust engine whenever it is there and can read the files; otherwise the
/// built-in one, so the app still works without the library beside it.
/// </summary>
public sealed class PreferredQueryEngine(bool allowRust = true) : IQueryEngine
{
    private readonly RustQueryEngine _rust = new();
    private readonly StreamingQueryEngine _builtIn = new();

    public bool HasRust => allowRust && RustQueryEngine.IsAvailable;

    public EngineRun Execute(QueryPlan plan, IReadOnlyList<RowsLocation> tables, IRowSink sink, int cores, CancellationToken cancel) =>
        HasRust && RustQueryEngine.Reads(tables)
            ? _rust.Execute(plan, tables, sink, cores, cancel)
            : _builtIn.Execute(plan, tables, sink, cores, cancel);
}
