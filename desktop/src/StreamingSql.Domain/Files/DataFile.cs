using StreamingSql.Domain.Common;

namespace StreamingSql.Domain.Files;

/// <summary>Where the person's file is, and which sheet of it when it is a workbook.</summary>
public sealed record FileLocation(string Path, string? Sheet = null)
{
    public string FileName => System.IO.Path.GetFileName(Path);
}

/// <summary>Where the rows are read from: the file itself, or the text copy made of a workbook's sheet.</summary>
public sealed record RowsLocation(string Path, char Delimiter);

/// <summary>A table's name and its columns: all a question needs to know about a file.</summary>
public sealed record TableShape(TableName Name, IReadOnlyList<string> Columns)
{
    public bool Has(string column) => Columns.Contains(column);
}

/// <summary>One file the person works with, seen as a table.</summary>
public sealed class DataFile
{
    public Guid Id { get; } = Guid.NewGuid();
    public TableName Name { get; private set; }
    public FileLocation Location { get; }
    public RowsLocation Rows { get; }
    public IReadOnlyList<string> Columns { get; }
    /// <summary>The sheets of the workbook; empty for a text file.</summary>
    public IReadOnlyList<string> Sheets { get; }
    /// <summary>The first rows, for looking at the file and for guessing which columns belong together.</summary>
    public IReadOnlyList<IReadOnlyList<string?>> Sample { get; }
    public long SizeBytes { get; }
    public long RowCount { get; }

    public DataFile(
        TableName name,
        FileLocation location,
        RowsLocation rows,
        IReadOnlyList<string> columns,
        IReadOnlyList<IReadOnlyList<string?>> sample,
        long sizeBytes,
        long rowCount,
        IReadOnlyList<string>? sheets = null)
    {
        if (columns.Count == 0) throw new DomainException($"{location.FileName} has no columns in its first row.");
        if (columns.Distinct().Count() != columns.Count)
            throw new DomainException($"{location.FileName} has two columns with the same name.");
        Name = name;
        Location = location;
        Rows = rows;
        Columns = columns;
        Sample = sample;
        SizeBytes = sizeBytes;
        RowCount = rowCount;
        Sheets = sheets ?? [];
    }

    public TableShape Shape => new(Name, Columns);

    public bool IsWorkbook => Sheets.Count > 0;

    internal void Rename(TableName name) => Name = name;
}
