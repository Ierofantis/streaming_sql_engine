using System.Text;

namespace StreamingSql.Infrastructure.Csv;

/// <summary>Writes rows as comma-separated text that a spreadsheet opens as it is.</summary>
public sealed class CsvWriter : IDisposable
{
    private static readonly char[] NeedsQuotes = [',', '"', '\n', '\r'];

    private readonly StreamWriter _writer;

    public CsvWriter(string path, bool byteOrderMark = false)
    {
        _writer = new StreamWriter(path, false, new UTF8Encoding(byteOrderMark), 1 << 16) { NewLine = "\r\n" };
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    public void Write(IReadOnlyList<string?> row)
    {
        for (var at = 0; at < row.Count; at++)
        {
            if (at > 0) _writer.Write(',');
            var cell = row[at];
            if (string.IsNullOrEmpty(cell)) continue;
            if (cell.IndexOfAny(NeedsQuotes) < 0 && cell[0] != ' ' && cell[^1] != ' ') _writer.Write(cell);
            else
            {
                _writer.Write('"');
                _writer.Write(cell.Replace("\"", "\"\""));
                _writer.Write('"');
            }
        }
        _writer.WriteLine();
    }

    public void Dispose() => _writer.Dispose();
}
