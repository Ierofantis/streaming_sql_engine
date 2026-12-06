using StreamingSql.Domain.Common;

namespace StreamingSql.Domain.Files;

/// <summary>
/// The files of one piece of work. It keeps them in the order they were added,
/// under names that never clash, and never more than <see cref="MaxFiles"/>.
/// </summary>
public sealed class Workspace
{
    public const int MaxFiles = 12;

    private readonly List<DataFile> _files = [];

    public IReadOnlyList<DataFile> Files => _files;

    public bool IsFull => _files.Count >= MaxFiles;

    public IReadOnlyList<TableShape> Shapes => _files.Select(file => file.Shape).ToList();

    /// <summary>A name for a new file that no file here has yet.</summary>
    public TableName NameFor(string path) => TableName.ForFile(path, _files.Select(file => file.Name));

    public void Add(DataFile file)
    {
        if (IsFull) throw new DomainException($"You can work with up to {MaxFiles} files at a time.");
        if (_files.Any(other => other.Name.Equals(file.Name)))
            throw new DomainException($"Another file is already named {file.Name}.");
        _files.Add(file);
    }

    /// <summary>Puts a file in the place of another, as when a different sheet of a workbook is chosen.</summary>
    public void Replace(Guid id, DataFile file)
    {
        var index = IndexOf(id);
        if (_files.Where((_, at) => at != index).Any(other => other.Name.Equals(file.Name)))
            throw new DomainException($"Another file is already named {file.Name}.");
        _files[index] = file;
    }

    public void Remove(Guid id) => _files.RemoveAt(IndexOf(id));

    public void Clear() => _files.Clear();

    public void Rename(Guid id, string name)
    {
        var file = _files[IndexOf(id)];
        var wanted = TableName.Of(name);
        if (_files.Any(other => other.Id != id && other.Name.Equals(wanted)))
            throw new DomainException($"Another file is already named {wanted}.");
        file.Rename(wanted);
    }

    public DataFile? Find(TableName name) => _files.FirstOrDefault(file => file.Name.Equals(name));

    /// <summary>Changes whenever a file, its name, its sheet or its columns change.</summary>
    public string Signature => string.Join("\n", _files.Select(file =>
        $"{file.Name}|{file.Location.Path}|{file.Location.Sheet}|{string.Join(",", file.Columns)}"));

    private int IndexOf(Guid id)
    {
        var index = _files.FindIndex(file => file.Id == id);
        return index >= 0 ? index : throw new DomainException("That file is no longer in the list.");
    }
}
