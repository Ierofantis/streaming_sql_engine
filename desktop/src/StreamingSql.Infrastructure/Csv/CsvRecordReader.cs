using System.Text;

namespace StreamingSql.Infrastructure.Csv;

/// <summary>
/// Reads delimited text one record at a time without keeping the file in memory.
/// Quoted fields may hold the delimiter, line breaks and doubled quotes. Blank
/// lines are skipped. A field becomes a string only when it is asked for.
/// </summary>
public sealed class CsvRecordReader : IDisposable
{
    private readonly TextReader _reader;
    private readonly char _delimiter;
    private readonly char[] _buffer = new char[1 << 16];
    private int _at;
    private int _filled;
    private char[] _chars = new char[1024];
    private int _count;
    private int[] _ends = new int[64];

    public CsvRecordReader(string path, char delimiter)
        : this(new StreamReader(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1 << 16, FileOptions.SequentialScan),
            Encoding.UTF8, detectEncodingFromByteOrderMarks: true, 1 << 16), delimiter)
    {
    }

    public CsvRecordReader(TextReader reader, char delimiter)
    {
        _reader = reader;
        _delimiter = delimiter;
    }

    public int FieldCount { get; private set; }

    /// <summary>Moves to the next record. False at the end of the text.</summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    public bool Read()
    {
        _count = 0;
        FieldCount = 0;
        var quoted = false;
        var any = false;
        var fieldStart = 0;
        while (true)
        {
            if (_at >= _filled && !Fill())
            {
                if (!any) return false;
                EndField();
                return true;
            }
            var c = _buffer[_at++];
            if (quoted)
            {
                if (c != '"') { Append(c); continue; }
                if ((_at < _filled || Fill()) && _buffer[_at] == '"') { Append('"'); _at++; }
                else quoted = false;
                continue;
            }
            if (c == '"' && _count == fieldStart) { quoted = true; any = true; continue; }
            if (c == _delimiter) { EndField(); fieldStart = _count; any = true; continue; }
            if (c == '\r') continue;
            if (c == '\n')
            {
                if (!any) continue;
                EndField();
                return true;
            }
            Append(c);
            any = true;
        }
    }

    /// <summary>The field's text, or null when it is empty or the record has no such field.</summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    public string? Text(int field)
    {
        if (field >= FieldCount) return null;
        var start = field == 0 ? 0 : _ends[field - 1];
        var length = _ends[field] - start;
        return length == 0 ? null : new string(_chars, start, length);
    }

    /// <summary>The field as it stands in the reader: good until the next Read.</summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    public ReadOnlySpan<char> Span(int field)
    {
        if (field >= FieldCount) return default;
        var start = field == 0 ? 0 : _ends[field - 1];
        return _chars.AsSpan(start, _ends[field] - start);
    }

    public string?[] All()
    {
        var row = new string?[FieldCount];
        for (var field = 0; field < row.Length; field++) row[field] = Text(field);
        return row;
    }

    private bool Fill()
    {
        _filled = _reader.Read(_buffer, 0, _buffer.Length);
        _at = 0;
        return _filled > 0;
    }

    private void Append(char c)
    {
        if (_count == _chars.Length) Array.Resize(ref _chars, _chars.Length * 2);
        _chars[_count++] = c;
    }

    private void EndField()
    {
        if (FieldCount == _ends.Length) Array.Resize(ref _ends, _ends.Length * 2);
        _ends[FieldCount++] = _count;
    }

    public void Dispose() => _reader.Dispose();
}
