using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using ExcelDataReader;
using StreamingSql.Domain.Common;
using StreamingSql.Infrastructure.Csv;

namespace StreamingSql.Infrastructure.Files;

/// <summary>A sheet of a workbook, written out as text.</summary>
public sealed record SheetCopy(string Path, string Sheet, IReadOnlyList<string> Sheets);

/// <summary>
/// Writes one sheet of a workbook as a CSV file, once: the copy is reused until
/// the workbook changes. The table starts at the first row that has anything in
/// it; rows that are empty across the table's width are left out.
/// </summary>
public sealed class ExcelSheets(AppFolders folders)
{
    public static readonly string[] Extensions = [".xlsx", ".xlsm", ".xlsb", ".xls"];

    static ExcelSheets() => Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);

    public SheetCopy AsCsv(string path, string? sheet)
    {
        try
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            using var reader = ExcelReaderFactory.CreateReader(stream);

            var sheets = new List<string>();
            do sheets.Add(reader.Name); while (reader.NextResult());
            if (sheets.Count == 0) throw new DomainException($"{Path.GetFileName(path)} has no sheets.");
            var wanted = sheet ?? sheets[0];
            if (!sheets.Contains(wanted))
                throw new DomainException($"{Path.GetFileName(path)} has no sheet named {wanted}. Its sheets are: {string.Join(", ", sheets)}.");

            var info = new FileInfo(path);
            var copy = Path.Combine(folders.Converted, Key($"{info.FullName}|{info.Length}|{info.LastWriteTimeUtc.Ticks}|{wanted}") + ".csv");
            if (File.Exists(copy)) return new SheetCopy(copy, wanted, sheets);

            reader.Reset();
            while (reader.Name != wanted) reader.NextResult();
            var partial = copy + ".part";
            using (var writer = new CsvWriter(partial))
            {
                var width = 0;
                while (reader.Read())
                {
                    var cells = new string[reader.FieldCount];
                    var last = -1;
                    for (var at = 0; at < cells.Length; at++)
                    {
                        cells[at] = CellText(reader.GetValue(at));
                        if (cells[at].Length > 0) last = at;
                    }
                    if (width == 0)
                    {
                        if (last < 0) continue;           // nothing yet: the table has not started
                        width = last + 1;
                    }
                    else if (cells.Take(width).All(cell => cell.Length == 0)) continue;
                    writer.Write(cells.Length >= width ? cells[..width] : [.. cells, .. new string[width - cells.Length]]);
                }
                if (width == 0) throw new DomainException($"The sheet {wanted} of {Path.GetFileName(path)} is empty.");
            }
            File.Move(partial, copy, overwrite: true);
            return new SheetCopy(copy, wanted, sheets);
        }
        catch (DomainException)
        {
            throw;
        }
        catch (Exception problem) when (problem is IOException or UnauthorizedAccessException)
        {
            throw new DomainException($"{Path.GetFileName(path)} could not be read. Close it in Excel if it is open. ({problem.Message})");
        }
        catch (Exception problem)
        {
            throw new DomainException($"{Path.GetFileName(path)} could not be read as a workbook: {problem.Message}");
        }
    }

    /// <summary>A cell as text: whole numbers without a decimal point, dates as 2024-01-31, yes/no as TRUE/FALSE.</summary>
    public static string CellText(object? value) => value switch
    {
        null => "",
        string text => text,
        bool flag => flag ? "TRUE" : "FALSE",
        DateTime date => date.TimeOfDay == TimeSpan.Zero
            ? date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)
            : date.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
        TimeSpan time => $"{(int)time.TotalHours:00}:{time.Minutes:00}:{time.Seconds:00}",
        double number => Number(number),
        float number => Number(number),
        IFormattable other => other.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "",
    };

    private static string Number(double number)
    {
        if (number == Math.Floor(number) && Math.Abs(number) < 1e15) return ((long)number).ToString(CultureInfo.InvariantCulture);
        var text = number.ToString("R", CultureInfo.InvariantCulture);
        return text.Contains('E') ? ((decimal)number).ToString(CultureInfo.InvariantCulture) : text;
    }

    private static string Key(string text) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text.ToLowerInvariant())))[..24].ToLowerInvariant();
}
