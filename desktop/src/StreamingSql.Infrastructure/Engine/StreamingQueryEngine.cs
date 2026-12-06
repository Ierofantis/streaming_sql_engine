using StreamingSql.Application;
using StreamingSql.Domain.Files;
using StreamingSql.Domain.Querying;
using StreamingSql.Infrastructure.Csv;

namespace StreamingSql.Infrastructure.Engine;

/// <summary>
/// Runs a plan by streaming. The first table is read from start to end and never
/// held in memory. Each joined table is read once into a compact index by its join
/// column, keeping only the columns the query touches; the indexes are built side
/// by side. Rows leave for the sink as soon as they are found.
/// </summary>
public sealed class StreamingQueryEngine : IQueryEngine
{
    public const string EngineName = "Built-in engine";

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    public EngineRun Execute(QueryPlan plan, IReadOnlyList<RowsLocation> tables, IRowSink sink, int cores, CancellationToken cancel)
    {
        var used = plan.ColumnsUsed();
        var slots = used.Select(SlotMap).ToArray();
        var widths = used.Select(columns => columns.Count).ToArray();

        var joined = new JoinedTable[plan.Joins.Count];
        Parallel.For(0, joined.Length, new ParallelOptions { CancellationToken = cancel, MaxDegreeOfParallelism = Math.Max(1, cores) }, step =>
            joined[step] = JoinedTable.Load(tables[step + 1], slots[step + 1], widths[step + 1], plan.Joins[step].RightColumn, cancel));

        using var reader = new CsvRecordReader(tables[0].Path, tables[0].Delimiter);
        reader.Read();                                        // the header
        var walk = new Walk(plan, reader, joined, slots, widths, sink);
        long read = 0;
        while (reader.Read())
        {
            if ((++read & 0xFFF) == 0) cancel.ThrowIfCancellationRequested();
            walk.Row();
        }
        return new EngineRun(walk.Found, EngineName, 1);                // the first file is read on one core
    }

    /// <summary>Where each used column of a file sits in the short rows kept in memory; -1 for the rest.</summary>
    private static int[] SlotMap(IReadOnlySet<int> columns)
    {
        var map = new int[columns.Count == 0 ? 0 : columns.Max() + 1];
        Array.Fill(map, -1);
        var next = 0;
        foreach (var column in columns.Order()) map[column] = next++;
        return map;
    }

    /// <summary>
    /// Takes one row of the first table through every join and on to the sink.
    /// A cell becomes a string only when a condition or the result needs it, so
    /// rows that find no match cost next to nothing.
    /// </summary>
    private sealed class Walk : IRow
    {
        private const int Unbound = -1;

        private readonly QueryPlan _plan;
        private readonly CsvRecordReader _reader;
        private readonly JoinedTable[] _joined;
        private readonly int[][] _slots;
        private readonly IRowSink _sink;
        /// <summary>For each joined table: the row in hand, or Unbound after a LEFT JOIN without a match.</summary>
        private readonly int[] _row;
        /// <summary>Cells of the rows in hand, made into text the first time they are asked for.</summary>
        private readonly string?[][] _cells;
        private readonly bool[][] _known;

        public Walk(QueryPlan plan, CsvRecordReader reader, JoinedTable[] joined, int[][] slots, int[] widths, IRowSink sink)
        {
            _plan = plan;
            _reader = reader;
            _joined = joined;
            _slots = slots;
            _sink = sink;
            _row = new int[plan.Tables.Count];
            _cells = widths.Select(width => new string?[width]).ToArray();
            _known = widths.Select(width => new bool[width]).ToArray();
        }

        public long Found { get; private set; }

        public bool Has(int table) => table == 0 || _row[table] != Unbound;

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        public string? Cell(int table, int column)
        {
            var slot = _slots[table][column];
            if (!_known[table][slot])
            {
                _cells[table][slot] = table == 0 ? _reader.Text(column) : _joined[table - 1].Text(_row[table], slot);
                _known[table][slot] = true;
            }
            return _cells[table][slot];
        }

        /// <summary>Takes the row the reader stands on.</summary>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        public void Row()
        {
            Array.Clear(_known[0]);
            Step(0);
        }

        /// <summary>A cell as it stands in the reader or in a joined table, without making a string of it.</summary>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        private ReadOnlySpan<char> Raw(int table, int column) =>
            table == 0 ? _reader.Span(column)
            : _row[table] == Unbound ? default
            : _joined[table - 1].Span(_row[table], _slots[table][column]);

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        private void Step(int step)
        {
            foreach (var filter in _plan.Filters[step])
                if (!Evaluator.Passes(filter, this)) return;

            if (step == _plan.Joins.Count)
            {
                var output = _plan.Output;
                var row = new string?[output.Count];
                for (var at = 0; at < row.Length; at++)
                    row[at] = Has(output[at].Table) ? Cell(output[at].Table, output[at].Column) : null;
                _sink.Write(row);
                Found++;
                return;
            }

            // A key from a table that found no match is NULL: it matches nothing, and a LEFT JOIN keeps the row.
            var join = _plan.Joins[step];
            var key = Raw(join.LeftTable, join.LeftColumn);
            var matched = false;
            if (!key.IsEmpty)
            {
                var table = _joined[step];
                for (var at = table.First(key); at >= 0; at = table.Next(at))
                {
                    matched = true;
                    Bind(step + 1, at);
                    Step(step + 1);
                }
            }
            if (!matched && join.KeepUnmatched)
            {
                Bind(step + 1, Unbound);
                Step(step + 1);
            }
        }

        private void Bind(int table, int row)
        {
            _row[table] = row;
            Array.Clear(_known[table]);
        }
    }

    /// <summary>
    /// A joined table in memory. The text of its cells sits end to end in large
    /// blocks, each row is a handful of numbers pointing into them, and the rows are
    /// found by join key through a hash table of row numbers. Nothing is allocated
    /// per row, so a table of millions of rows costs little more than its text.
    /// </summary>
    private sealed class JoinedTable
    {
        private const int BlockSize = 1 << 20;

        private readonly int _width;
        private readonly int _keySlot;
        private readonly List<char[]> _blocks = [];
        private int _used = BlockSize;
        /// <summary>Per cell: block, start and length, packed.</summary>
        private long[] _cells = new long[1024];
        /// <summary>Per row: the next row with the same key, or -1.</summary>
        private int[] _next = new int[256];
        /// <summary>Per first row of a key: the last row with that key.</summary>
        private int[] _last = new int[256];
        /// <summary>Open addressing: the first row of a key, plus one; 0 is empty.</summary>
        private int[] _buckets = new int[1024];
        private int _rows;
        private int _keys;

        private JoinedTable(int width, int keySlot)
        {
            _width = width;
            _keySlot = keySlot;
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        public static JoinedTable Load(RowsLocation location, int[] slots, int width, int keyColumn, CancellationToken cancel)
        {
            var table = new JoinedTable(width, slots[keyColumn]);
            var mine = slots.Select((slot, column) => (slot, column)).Where(pair => pair.slot >= 0).ToArray();
            using var reader = new CsvRecordReader(location.Path, location.Delimiter);
            reader.Read();
            long read = 0;
            while (reader.Read())
            {
                if ((++read & 0xFFF) == 0) cancel.ThrowIfCancellationRequested();
                var key = reader.Span(keyColumn);
                if (key.IsEmpty) continue;                    // an empty key matches nothing
                table.Add(reader, mine, key);
            }
            return table;
        }

        /// <summary>The first row with this key, or -1.</summary>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        public int First(ReadOnlySpan<char> key)
        {
            var mask = _buckets.Length - 1;
            for (var at = string.GetHashCode(key) & mask; _buckets[at] != 0; at = (at + 1) & mask)
            {
                var row = _buckets[at] - 1;
                if (Span(row, _keySlot).SequenceEqual(key)) return row;
            }
            return -1;
        }

        public int Next(int row) => _next[row];

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        public string? Text(int row, int slot)
        {
            var span = Span(row, slot);
            return span.IsEmpty ? null : new string(span);
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        public ReadOnlySpan<char> Span(int row, int slot)
        {
            var cell = _cells[(long)row * _width + slot];
            return _blocks[(int)(cell >> 42)].AsSpan((int)(cell >> 22) & 0xFFFFF, (int)cell & 0x3FFFFF);
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        private void Add(CsvRecordReader reader, (int slot, int column)[] mine, ReadOnlySpan<char> key)
        {
            var row = _rows++;
            var needed = (long)_rows * _width;
            if (needed > _cells.LongLength) Array.Resize(ref _cells, checked((int)Math.Max(needed, Math.Min(_cells.LongLength * 2, Array.MaxLength))));
            if (_rows > _next.Length)
            {
                Array.Resize(ref _next, _next.Length * 2);
                Array.Resize(ref _last, _last.Length * 2);
            }
            foreach (var (slot, column) in mine) _cells[(long)row * _width + slot] = Keep(reader.Span(column));
            _next[row] = -1;

            if (_keys * 2 >= _buckets.Length) Grow();
            var mask = _buckets.Length - 1;
            var at = string.GetHashCode(key) & mask;
            for (; _buckets[at] != 0; at = (at + 1) & mask)
            {
                var head = _buckets[at] - 1;
                if (!Span(head, _keySlot).SequenceEqual(key)) continue;
                _next[_last[head]] = row;                     // the key again: after the others, in file order
                _last[head] = row;
                return;
            }
            _buckets[at] = row + 1;
            _last[row] = row;
            _keys++;
        }

        /// <summary>Copies a cell's text into the blocks and returns where it is.</summary>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
        private long Keep(ReadOnlySpan<char> text)
        {
            if (text.IsEmpty) return 0;
            if (text.Length > 0x3FFFFF) text = text[..0x3FFFFF];
            if (text.Length > BlockSize - _used)
            {
                if (text.Length > BlockSize / 4)
                {
                    _blocks.Add(text.ToArray());              // a very long cell gets a block to itself
                    return (long)(_blocks.Count - 1) << 42 | (uint)text.Length;
                }
                _blocks.Add(new char[BlockSize]);
                _used = 0;
            }
            text.CopyTo(_blocks[^1].AsSpan(_used));
            var cell = (long)(_blocks.Count - 1) << 42 | (long)_used << 22 | (uint)text.Length;
            _used += text.Length;
            return cell;
        }

        private void Grow()
        {
            var old = _buckets;
            _buckets = new int[old.Length * 2];
            var mask = _buckets.Length - 1;
            foreach (var entry in old)
            {
                if (entry == 0) continue;
                var at = string.GetHashCode(Span(entry - 1, _keySlot)) & mask;
                while (_buckets[at] != 0) at = (at + 1) & mask;
                _buckets[at] = entry;
            }
        }
    }
}
