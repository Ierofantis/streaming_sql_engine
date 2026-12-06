using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Infrastructure.Csv;

namespace StreamingSql.Infrastructure.Files;

/// <summary>Looks at a text file or a workbook: its columns, its first rows, how many rows it has.</summary>
public sealed class FileInspector(ExcelSheets excel) : IFileInspector
{
    public const int SampleRows = 2000;

    private static readonly string[] TextFiles = [".csv", ".tsv", ".txt", ".tab"];

    public static IReadOnlyList<string> Extensions => [.. TextFiles, .. ExcelSheets.Extensions];

    public FileInspection Inspect(string path, string? sheet)
    {
        if (!File.Exists(path)) throw new DomainException($"There is no file at {path}.");
        var extension = Path.GetExtension(path).ToLowerInvariant();
        var size = new FileInfo(path).Length;

        if (ExcelSheets.Extensions.Contains(extension))
        {
            var copy = excel.AsCsv(path, sheet);
            return Read(copy.Path, ',', size, copy.Sheet, copy.Sheets);
        }
        if (!TextFiles.Contains(extension))
            throw new DomainException($"{Path.GetFileName(path)} is not an Excel or CSV file.");
        return Read(path, Delimiter(path), size, null, []);
    }

    private static FileInspection Read(string path, char delimiter, long size, string? sheet, IReadOnlyList<string> sheets)
    {
        try
        {
            using var reader = new CsvRecordReader(path, delimiter);
            if (!reader.Read()) throw new DomainException($"{Path.GetFileName(path)} is empty.");
            var columns = Header(reader.All());
            var sample = new List<IReadOnlyList<string?>>();
            while (sample.Count < SampleRows && reader.Read())
            {
                var row = new string?[columns.Count];
                for (var at = 0; at < row.Length; at++) row[at] = reader.Text(at);
                sample.Add(row);
            }
            return new FileInspection(new RowsLocation(path, delimiter), columns, sample, size, CountRows(path), sheet, sheets);
        }
        catch (IOException problem)
        {
            throw new DomainException($"{Path.GetFileName(path)} could not be read: {problem.Message}");
        }
        catch (UnauthorizedAccessException)
        {
            throw new DomainException($"You do not have permission to read {Path.GetFileName(path)}.");
        }
    }

    /// <summary>Column names from the first row: trimmed, never empty, never twice the same.</summary>
    private static List<string> Header(string?[] cells)
    {
        var names = new List<string>();
        for (var at = 0; at < cells.Length; at++)
        {
            var name = cells[at]?.Trim() ?? "";
            if (name.Length == 0) name = $"column_{at + 1}";
            var unique = name;
            for (var n = 2; names.Contains(unique); n++) unique = $"{name}_{n}";
            names.Add(unique);
        }
        while (names.Count > 1 && cells[names.Count - 1] is null) names.RemoveAt(names.Count - 1);
        return names;
    }

    /// <summary>The delimiter that splits the first line into the most fields.</summary>
    private static char Delimiter(string path)
    {
        if (Path.GetExtension(path).ToLowerInvariant() is ".tsv" or ".tab") return '\t';
        using var reader = new StreamReader(path);
        var line = reader.ReadLine() ?? "";
        var best = ',';
        var most = 0;
        foreach (var candidate in new[] { ',', ';', '\t', '|' })
        {
            var count = 0;
            var quoted = false;
            foreach (var c in line)
            {
                if (c == '"') quoted = !quoted;
                else if (c == candidate && !quoted) count++;
            }
            if (count > most) (best, most) = (candidate, count);
        }
        return best;
    }

    /// <summary>Lines after the first. A line break inside a quoted cell counts as a row, which is rare.</summary>
    private static long CountRows(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1 << 20, FileOptions.SequentialScan);
        var buffer = new byte[1 << 20];
        long lines = 0;
        byte last = (byte)'\n';
        int read;
        while ((read = stream.Read(buffer, 0, buffer.Length)) > 0)
        {
            lines += buffer.AsSpan(0, read).Count((byte)'\n');
            last = buffer[read - 1];
        }
        if (last != (byte)'\n') lines++;
        return Math.Max(0, lines - 1);
    }
}
