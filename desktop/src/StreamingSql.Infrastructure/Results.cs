using System.Diagnostics;
using StreamingSql.Application;
using StreamingSql.Infrastructure.Csv;

namespace StreamingSql.Infrastructure;

/// <summary>Result files in the app's own folder. Only the latest few are kept.</summary>
public sealed class ResultFiles(AppFolders folders) : IResultFiles
{
    private const int Kept = 5;

    public IResultFile Create(IReadOnlyList<string> columns)
    {
        var folder = folders.Results;
        foreach (var old in new DirectoryInfo(folder).GetFiles("result-*.csv").OrderByDescending(file => file.LastWriteTimeUtc).Skip(Kept - 1))
        {
            try { old.Delete(); }
            catch (IOException) { }                           // open in a spreadsheet: leave it
            catch (UnauthorizedAccessException) { }
        }
        return new ResultFile(Path.Combine(folder, $"result-{DateTime.Now:yyyyMMdd-HHmmss-fff}.csv"), columns);
    }

    private sealed class ResultFile : IResultFile
    {
        private readonly CsvWriter _writer;

        public string Path { get; }

        public ResultFile(string path, IReadOnlyList<string> columns)
        {
            Path = path;
            _writer = new CsvWriter(path, byteOrderMark: true);
            _writer.Write(columns);
        }

        public void Write(string?[] row) => _writer.Write(row);

        public void Dispose() => _writer.Dispose();
    }
}

/// <summary>The memory this app holds, as the operating system counts it.</summary>
public sealed class ProcessMemory : IMemoryProbe
{
    private readonly Process _process = Process.GetCurrentProcess();

    public double UsedMb()
    {
        _process.Refresh();
        return _process.PrivateMemorySize64 / (1024.0 * 1024.0);
    }
}
