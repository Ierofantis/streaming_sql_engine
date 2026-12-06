using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;

namespace StreamingSql.Application;

/// <summary>Step one: the files the person works with.</summary>
public sealed class WorkspaceService(IFileInspector inspector, ISampleFiles samples)
{
    public Workspace Workspace { get; } = new();

    /// <summary>Adds a file under a name made from its file name.</summary>
    public async Task<DataFile> AddAsync(string path, CancellationToken cancel = default)
    {
        path = Clean(path);
        if (Workspace.IsFull) throw new DomainException($"You can work with up to {Workspace.MaxFiles} files at a time.");
        if (Workspace.Files.Any(file => Same(file.Location.Path, path) && !file.IsWorkbook))
            throw new DomainException($"{Path.GetFileName(path)} is already in the list.");
        var name = Workspace.NameFor(path);
        var file = await Task.Run(() => Read(name, path, null), cancel);
        Workspace.Add(file);
        return file;
    }

    /// <summary>Reads another sheet of a workbook in place of the one in the list.</summary>
    public async Task<DataFile> ChooseSheetAsync(Guid id, string sheet, CancellationToken cancel = default)
    {
        var current = Workspace.Files.First(file => file.Id == id);
        var file = await Task.Run(() => Read(current.Name, current.Location.Path, sheet), cancel);
        Workspace.Replace(id, file);
        return file;
    }

    public void Rename(Guid id, string name) => Workspace.Rename(id, name);

    public void Remove(Guid id) => Workspace.Remove(id);

    /// <summary>Replaces the list with freshly written sample files.</summary>
    /// <summary>What sample files of this size would take on disk, and what is free there.</summary>
    public (long DiskBytes, long FreeBytes) SampleEstimate(SampleSize size, int files) =>
        (samples.EstimateBytes(size.Rows, files), samples.FreeBytes);

    public async Task UseSamplesAsync(int rows, int files, IProgress<double>? progress = null, CancellationToken cancel = default)
    {
        var size = SampleSize.Of(rows);
        var written = await Task.Run(() => samples.Create(size.Rows, files, progress, cancel), cancel);
        var read = await Task.Run(() => written.Select(sample => Read(TableName.Of(sample.Name), sample.Path, null)).ToList(), cancel);
        Workspace.Clear();
        foreach (var file in read) Workspace.Add(file);
    }

    private DataFile Read(TableName name, string path, string? sheet)
    {
        var seen = inspector.Inspect(path, sheet);
        return new DataFile(name, new FileLocation(path, seen.Sheet), seen.Rows, seen.Columns, seen.Sample,
            seen.SizeBytes, seen.RowCount, seen.Sheets);
    }

    private static string Clean(string path)
    {
        var text = (path ?? "").Trim().Trim('"').Trim();
        if (text.Length == 0) throw new DomainException("Paste the path to a file first.");
        return Path.GetFullPath(text);
    }

    private static bool Same(string a, string b) => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);
}
