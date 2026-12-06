using System.Collections.ObjectModel;
using System.Windows.Input;
using Microsoft.Win32;
using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Infrastructure.Files;

namespace StreamingSql.Desktop.ViewModels;

/// <summary>A file in the list of step one.</summary>
public sealed class FileItem : Observable
{
    private readonly FilesViewModel _owner;
    private string _name;
    private string? _problem;
    private string? _sheet;
    private bool _isShown;

    public FileItem(FilesViewModel owner, DataFile file)
    {
        _owner = owner;
        File = file;
        _name = file.Name.Value;
        _sheet = file.Location.Sheet;
        Remove = new Command(() => _owner.Remove(this));
        Show = new Command(() => _owner.Show(this));
    }

    public DataFile File { get; }
    public ICommand Remove { get; }
    public ICommand Show { get; }
    // Seen as a tab over the preview.
    public ICommand Click => Show;
    public string Label => Name;
    public bool IsOn => IsShown;
    public string FileName => File.Location.FileName;
    public string Path => File.Location.Path;
    public string Detail => $"{Fmt.Plural(File.RowCount, "row", "rows")} · {Fmt.Plural(File.Columns.Count, "column", "columns")} · {Fmt.Size(File.SizeBytes)}";
    public IReadOnlyList<string> Sheets => File.Sheets;
    public bool HasSheets => File.Sheets.Count > 1;

    /// <summary>The name the file goes by in the question. A name that cannot be used is kept on screen with the reason.</summary>
    public string Name
    {
        get => _name;
        set
        {
            if (!Set(ref _name, value)) return;
            Changed(nameof(Label));
            Problem = _owner.Rename(this, value);
        }
    }

    public string? Problem
    {
        get => _problem;
        private set
        {
            Set(ref _problem, value);
            Changed(nameof(HasProblem));
        }
    }

    public bool HasProblem => Problem is not null;

    public string? Sheet
    {
        get => _sheet;
        set
        {
            if (value is null || !Set(ref _sheet, value)) return;
            _owner.ChooseSheet(this, value);
        }
    }

    public bool IsShown { get => _isShown; set { Set(ref _isShown, value); Changed(nameof(IsOn)); } }
}

/// <summary>Step one: which files to work with.</summary>
public sealed class FilesViewModel : Observable
{
    private readonly ShellViewModel _shell;
    private readonly WorkspaceService _service;
    private string _pathText = "";
    private bool _isBusy;
    private bool _creating;
    private IReadOnlyList<string> _previewColumns = [];
    private IReadOnlyList<string?[]> _previewRows = [];
    private string _previewNote = "";

    public FilesViewModel(ShellViewModel shell, WorkspaceService service)
    {
        _shell = shell;
        _service = service;
        _sampleFiles = SampleFileChoices[0];
        SizesChanged();
        Pick = new Command(PickFiles, () => !IsBusy);
        AddPath = new Command(() => _ = AddAsync([PathText], clearPath: true), () => !IsBusy && PathText.Trim().Length > 0);
        CreateSamples = new Command(() =>
        {
            if (_creating) _stopCreating?.Cancel();
            else _ = CreateSamplesAsync();
        }, () => _creating || (!IsBusy && SampleOk));
        Continue = new Command(() => _shell.Go(2), () => CanContinue);
    }

    public ObservableCollection<FileItem> Items { get; } = [];
    public ICommand Pick { get; }
    public ICommand AddPath { get; }
    public ICommand CreateSamples { get; }
    public ICommand Continue { get; }

    public IReadOnlyList<Choice<int>> SampleFileChoices { get; } =
    [
        new(2, "2 files: catalog, supplier"), new(3, "3 files: + warehouse"), new(4, "4 files: + web shop"),
    ];

    private static readonly (int Rows, string Label)[] QuickSizes =
    [
        (200_000, "200 thousand"), (1_000_000, "1 million"), (5_000_000, "5 million"),
        (20_000_000, "20 million"), (50_000_000, "50 million"), (100_000_000, "100 million"),
    ];

    /// <summary>
    /// Roughly what a joined file holds in memory, per row: the Rust engine keeps an
    /// index of ten bytes a row and reads the file where it is; the built-in engine keeps the cells.
    /// </summary>
    private static readonly long MemoryPerJoinedRow = Infrastructure.Engine.RustQueryEngine.IsAvailable ? 10 : 150;

    private Choice<int> _sampleFiles;
    private string _sampleRowsText = "200,000";
    private SampleSize? _sampleSize;
    private CancellationTokenSource? _stopCreating;
    private double _created;

    public ObservableCollection<Pick> SampleSizes { get; } = [];

    public Choice<int> SampleFiles
    {
        get => _sampleFiles;
        set
        {
            _sampleFiles = value ?? _sampleFiles;
            SizesChanged();
        }
    }

    /// <summary>Rows in each sample file, as the person writes it: 3,000,000, 500k, 25 million.</summary>
    public string SampleRowsText
    {
        get => _sampleRowsText;
        set
        {
            Set(ref _sampleRowsText, value);
            SizesChanged();
        }
    }

    public bool SampleOk => _sampleSize is not null;
    public string SampleHint { get; private set; } = "";
    /// <summary>Said when the size is more than this computer can take.</summary>
    public string SampleWarning { get; private set; } = "";
    public bool HasSampleWarning => SampleWarning.Length > 0;

    private void SizesChanged()
    {
        SampleWarning = "";
        try
        {
            _sampleSize = SampleSize.Parse(_sampleRowsText);
            var files = _sampleFiles.Value;
            var (disk, free) = _service.SampleEstimate(_sampleSize, files);
            var memory = (files - 1) * (long)_sampleSize.Rows * MemoryPerJoinedRow;
            var installed = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
            SampleHint = $"{_sampleSize} rows each · about {Fmt.Size(disk)} on disk · joining them needs about {Fmt.Size(memory)} of memory";
            if (disk > free) SampleWarning = $"The disk has only {Fmt.Size(free)} free.";
            else if (memory > installed * 0.8)
                SampleWarning = $"This computer has {Fmt.Size(installed)} of memory. The files can be written, but a query that joins them all will run short of it.";
        }
        catch (DomainException problem)
        {
            _sampleSize = null;
            SampleHint = problem.Message;
        }
        ViewModels.Pick.Sync(SampleSizes, QuickSizes.Select(quick =>
            (quick.Label, _sampleSize?.Rows == quick.Rows, (Action)(() => SampleRowsText = Fmt.Count(quick.Rows)))));
        Changed(nameof(SampleHint), nameof(SampleWarning), nameof(HasSampleWarning), nameof(SampleOk));
        CommandManager.InvalidateRequerySuggested();
    }

    public string PathText { get => _pathText; set => Set(ref _pathText, value); }

    public bool IsBusy
    {
        get => _isBusy;
        private set
        {
            Set(ref _isBusy, value);
            Changed(nameof(Note), nameof(SampleLabel));
        }
    }

    public bool HasFiles => Items.Count > 0;
    public bool CanContinue => Items.Count > 0 && !IsBusy && Items.All(item => !item.HasProblem);
    public string SampleLabel => _creating ? "Stop" : "Create sample files";

    public string Note => IsBusy
        ? _creating ? _created >= 1 ? "Reading the sample files…" : $"Writing the sample files… {_created:P0}" : "Reading…"
        : Items.Count switch
        {
            0 => "",
            _ when Items.Any(item => item.HasProblem) => "A file needs another name.",
            1 => "1 file ready.",
            var count => $"{count} files ready.",
        };

    public IReadOnlyList<string> PreviewColumns { get => _previewColumns; private set => Set(ref _previewColumns, value); }
    public IReadOnlyList<string?[]> PreviewRows { get => _previewRows; private set => Set(ref _previewRows, value); }
    public string PreviewNote { get => _previewNote; private set => Set(ref _previewNote, value); }

    public async Task AddAsync(IEnumerable<string> paths, bool clearPath = false)
    {
        if (IsBusy) return;
        IsBusy = true;
        var problems = new List<string>();
        Guid? added = null;
        foreach (var path in paths)
        {
            try { added = (await _service.AddAsync(path)).Id; }
            catch (DomainException problem) { problems.Add(problem.Message); }
        }
        IsBusy = false;
        if (problems.Count > 0) _shell.Fail(string.Join(" ", problems.Distinct()));
        else if (clearPath) PathText = "";
        Sync(added);
    }

    public async Task CreateSamplesAsync(int? rows = null, int? files = null)
    {
        if (IsBusy) return;
        if (rows is null && _sampleSize is null) return;
        _creating = true;
        _created = 0;
        IsBusy = true;
        _stopCreating = new CancellationTokenSource();
        var progress = new Progress<double>(share =>
        {
            _created = share;
            Changed(nameof(Note));
        });
        try
        {
            await _service.UseSamplesAsync(rows ?? _sampleSize!.Rows, files ?? SampleFiles.Value, progress, _stopCreating.Token);
        }
        catch (OperationCanceledException)
        {
            // Stopped by the person: the half-written file is gone, the files in the list stay.
        }
        catch (Exception problem) when (problem is DomainException or IOException)
        {
            _shell.Fail($"The sample files could not be written: {problem.Message}");
        }
        _stopCreating.Dispose();
        _stopCreating = null;
        _creating = false;
        IsBusy = false;
        Sync(null);
    }

    internal string? Rename(FileItem item, string name)
    {
        try
        {
            _service.Rename(item.File.Id, name);
            Changed(nameof(Note), nameof(CanContinue));
            return null;
        }
        catch (DomainException problem)
        {
            Changed(nameof(Note), nameof(CanContinue));
            return problem.Message;
        }
    }

    internal async void ChooseSheet(FileItem item, string sheet)
    {
        if (IsBusy) return;
        IsBusy = true;
        try { await _service.ChooseSheetAsync(item.File.Id, sheet); }
        catch (DomainException problem) { _shell.Fail(problem.Message); }
        IsBusy = false;
        Sync(item.File.Id);
    }

    internal void Remove(FileItem item)
    {
        _service.Remove(item.File.Id);
        Sync(null);
    }

    internal void Show(FileItem item)
    {
        foreach (var other in Items) other.IsShown = other == item;
        PreviewColumns = item.File.Columns;
        PreviewRows = item.File.Sample.Take(50).Select(row => row.ToArray()).ToList();
        PreviewNote = item.File.RowCount > PreviewRows.Count
            ? $"First {PreviewRows.Count} of {Fmt.Count(item.File.RowCount)} rows"
            : Fmt.Plural(item.File.RowCount, "row", "rows");
    }

    /// <summary>Brings the list on screen in line with the workspace.</summary>
    private void Sync(Guid? show)
    {
        var shown = show ?? Items.FirstOrDefault(item => item.IsShown)?.File.Id;
        Items.Clear();
        foreach (var file in _service.Workspace.Files) Items.Add(new FileItem(this, file));
        var item = Items.FirstOrDefault(candidate => candidate.File.Id == shown) ?? Items.FirstOrDefault();
        if (item is not null) Show(item);
        else
        {
            PreviewColumns = [];
            PreviewRows = [];
        }
        Changed(nameof(HasFiles), nameof(CanContinue), nameof(Note));
        CommandManager.InvalidateRequerySuggested();
    }

    private void PickFiles()
    {
        var patterns = string.Join(";", FileInspector.Extensions.Select(extension => "*" + extension));
        var dialog = new OpenFileDialog
        {
            Title = "Choose files",
            Multiselect = true,
            Filter = $"Excel and CSV files|{patterns}|All files|*.*",
        };
        if (dialog.ShowDialog() == true) _ = AddAsync(dialog.FileNames);
    }
}
