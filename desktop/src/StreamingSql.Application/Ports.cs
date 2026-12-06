using StreamingSql.Domain.Files;
using StreamingSql.Domain.Querying;

namespace StreamingSql.Application;

// What the use cases need from the outside world. Infrastructure provides it.

/// <summary>What a look at a file found.</summary>
public sealed record FileInspection(
    RowsLocation Rows,
    IReadOnlyList<string> Columns,
    IReadOnlyList<IReadOnlyList<string?>> Sample,
    long SizeBytes,
    long RowCount,
    string? Sheet,
    IReadOnlyList<string> Sheets);

public interface IFileInspector
{
    /// <summary>Reads a file's columns and first rows. For a workbook, the given sheet or else its first.</summary>
    FileInspection Inspect(string path, string? sheet);
}

/// <summary>Where the rows of a result go, one at a time, as they are found.</summary>
public interface IRowSink
{
    void Write(string?[] row);
}

/// <summary>How a run went: the rows it found, the engine that did the work and the cores it really used.</summary>
public sealed record EngineRun(long RowsFound, string Engine, int Cores);

public interface IQueryEngine
{
    /// <summary>Runs the plan over the tables' rows, in the plan's order, on at most that many cores.</summary>
    EngineRun Execute(QueryPlan plan, IReadOnlyList<RowsLocation> tables, IRowSink sink, int cores, CancellationToken cancel);
}

public interface IResultFile : IRowSink, IDisposable
{
    string Path { get; }
}

public interface IResultFiles
{
    IResultFile Create(IReadOnlyList<string> columns);
}

public interface IMemoryProbe
{
    /// <summary>Megabytes of memory the app holds right now.</summary>
    double UsedMb();
}

public sealed record ChatMessage(string Role, string Content);

/// <summary>A language model that answers a conversation with text.</summary>
public interface ILanguageModel
{
    bool Ready { get; }
    string Model { get; }
    void UseKey(string key);
    Task<string> CompleteAsync(IReadOnlyList<ChatMessage> messages, CancellationToken cancel);
}

public sealed record SampleFile(string Name, string Path);

public interface ISampleFiles
{
    /// <summary>Writes two to four sample files about the same products and says where they are.</summary>
    /// <summary>Progress is told as a share from 0 to 1. Sample files of other sizes are cleared away first.</summary>
    IReadOnlyList<SampleFile> Create(int rows, int files, IProgress<double>? progress, CancellationToken cancel);

    /// <summary>Roughly how much room the files take on disk.</summary>
    long EstimateBytes(int rows, int files);

    /// <summary>Room left on the disk the files go to.</summary>
    long FreeBytes { get; }
}
