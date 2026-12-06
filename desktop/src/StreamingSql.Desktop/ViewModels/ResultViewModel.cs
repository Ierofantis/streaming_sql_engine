using System.Collections.ObjectModel;
using System.Windows;
using System.Windows.Input;
using Microsoft.Win32;
using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Runs;

namespace StreamingSql.Desktop.ViewModels;

/// <summary>A line of "Earlier runs".</summary>
public sealed class RunRow(Run run, Action<Run> reuse)
{
    public string Started { get; } = run.StartedAt.ToString("HH:mm:ss");
    public string Query { get; } = string.Join(" ", run.Sql.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
    public string Rows { get; } = Fmt.Count(run.RowsFound);
    public string Time { get; } = Fmt.Duration(run.Elapsed);
    public string Rate { get; } = Fmt.Count(run.RowsPerSecond);
    public string Peak { get; } = $"{Fmt.Mb(run.PeakMemoryMb)} MB";
    public string Engine { get; } = run.Engine is null ? "–" : $"{run.Engine.Replace(" engine", "")} · {run.CoresUsed}";
    public string State { get; } = run.State switch
    {
        RunState.Done => "Done", RunState.Failed => "Failed", RunState.Cancelled => "Stopped", _ => "Running",
    };
    public ICommand Reuse { get; } = new Command(() => reuse(run));
}

/// <summary>Step three: the run as it happens, and what it found.</summary>
public sealed class ResultViewModel : Observable
{
    private readonly ShellViewModel _shell;
    private readonly RunService _runs;
    private CancellationTokenSource? _cancel;
    private string _sql = "";
    private string _status = "No run yet";
    private string _state = "idle";
    private string _rows = "–", _rowsSub = "No run yet";
    private string _rate = "–";
    private string _memory = "–", _memorySub = "Used by this run alone";
    private string _time = "–", _timeUnit = "s", _timeSub = "Idle";
    private IReadOnlyList<Point> _ratePoints = [];
    private IReadOnlyList<Point> _memoryPoints = [];
    private IReadOnlyList<string> _columns = [];
    private IReadOnlyList<string?[]> _firstRows = [];
    private string _tableNote = "";
    private string? _resultPath;
    private int _tab;
    private string _python = "";
    private bool _copied;

    public ResultViewModel(ShellViewModel shell, RunService runs)
    {
        _shell = shell;
        _runs = runs;
        RunOrStop = new Command(() =>
        {
            if (IsRunning) _cancel?.Cancel();
            else _ = RunAsync(_sql);
        }, () => IsRunning || _sql.Length > 0 || _shell.Question.SqlOk);
        Back = new Command(() => _shell.Go(2));
        Save = new Command(SaveCsv, () => _resultPath is not null);
        Copy = new Command(() =>
        {
            try
            {
                Clipboard.SetText(Tab == 1 ? _sql : Python);
                Copied = true;
            }
            catch (System.Runtime.InteropServices.ExternalException)
            {
                _shell.Fail("The clipboard is busy. Try again in a moment.");
            }
        });
        SetTab(0);
    }

    public ShellViewModel Shell => _shell;
    public ObservableCollection<Pick> Tabs { get; } = [];
    public ObservableCollection<RunRow> History { get; } = [];
    public ICommand RunOrStop { get; }
    public ICommand Back { get; }
    public ICommand Save { get; }
    public ICommand Copy { get; }

    public bool IsRunning => _cancel is not null;
    public string RunLabel => IsRunning ? "Stop" : _state == "idle" ? "Run" : "Run again";
    public string RunGlyph => IsRunning ? "" : "";

    public string Status { get => _status; private set => Set(ref _status, value); }
    /// <summary>idle, running, done, failed or stopped: the colour of the status line.</summary>
    public string State
    {
        get => _state;
        private set
        {
            Set(ref _state, value);
            Changed(nameof(RunLabel), nameof(RunGlyph), nameof(IsRunning));
        }
    }

    public string Rows { get => _rows; private set => Set(ref _rows, value); }
    public string RowsSub { get => _rowsSub; private set => Set(ref _rowsSub, value); }
    public string Rate { get => _rate; private set => Set(ref _rate, value); }
    public string Memory { get => _memory; private set => Set(ref _memory, value); }
    public string MemorySub { get => _memorySub; private set => Set(ref _memorySub, value); }
    public string Time { get => _time; private set => Set(ref _time, value); }
    public string TimeUnit { get => _timeUnit; private set => Set(ref _timeUnit, value); }
    public string TimeSub { get => _timeSub; private set => Set(ref _timeSub, value); }
    public IReadOnlyList<Point> RatePoints { get => _ratePoints; private set => Set(ref _ratePoints, value); }
    public IReadOnlyList<Point> MemoryPoints { get => _memoryPoints; private set => Set(ref _memoryPoints, value); }

    public IReadOnlyList<string> Columns { get => _columns; private set => Set(ref _columns, value); }
    public IReadOnlyList<string?[]> FirstRows { get => _firstRows; private set => Set(ref _firstRows, value); }
    public string TableNote { get => _tableNote; private set => Set(ref _tableNote, value); }
    public string Query => _sql;
    public string Python { get => _python; private set => Set(ref _python, value); }
    public bool Copied { get => _copied; private set { Set(ref _copied, value); Changed(nameof(CopyLabel)); } }
    public string CopyLabel => Copied ? "Copied" : "Copy";

    public int Tab
    {
        get => _tab;
        private set
        {
            Set(ref _tab, value);
            Copied = false;
            Changed(nameof(ShowGrid), nameof(ShowEmpty), nameof(ShowQuery), nameof(ShowPython), nameof(ShowCode), nameof(CanSave));
        }
    }

    public bool ShowGrid => Tab == 0 && Columns.Count > 0;
    public bool ShowEmpty => Tab == 0 && Columns.Count == 0;
    public bool ShowQuery => Tab == 1;
    public bool ShowPython => Tab == 2;
    public bool ShowCode => Tab != 0;
    public bool CanSave => Tab == 0 && _resultPath is not null;
    public bool HasHistory => History.Count > 1;

    /// <summary>Called on arriving at the step without a run: the query from step two is the one to run.</summary>
    public void Enter()
    {
        if (IsRunning || _sql.Length > 0) return;
        if (_shell.Question.SqlOk) Take(_shell.Question.Sql);
    }

    public async Task RunAsync(string sql)
    {
        if (IsRunning) return;
        if (sql.Length == 0) sql = _shell.Question.Sql;
        Take(sql);
        _cancel = new CancellationTokenSource();
        Columns = [];
        FirstRows = [];
        _resultPath = null;
        TableNote = "";
        RatePoints = [];
        MemoryPoints = [];
        Rows = "0";
        RowsSub = "So far";
        Rate = "–";
        Memory = "–";
        Time = "0.0";
        TimeUnit = "s";
        TimeSub = "Running";
        Status = "Running…";
        State = "running";
        RefreshTab();
        try
        {
            var result = await _runs.RunAsync(_shell.Workspace, sql, _shell.Cores.Value, Measured, _cancel.Token);
            Show(result);
        }
        catch (DomainException problem)
        {
            Status = "The query cannot run";
            State = "failed";
            TimeSub = "Did not start";
            Rows = "–";
            RowsSub = "No run";
            _shell.Fail(problem.Message);
        }
        finally
        {
            _cancel.Dispose();
            _cancel = null;
            Changed(nameof(IsRunning), nameof(RunLabel), nameof(RunGlyph));
            CommandManager.InvalidateRequerySuggested();
        }
    }

    private void Take(string sql)
    {
        _sql = sql.Trim();
        Python = PythonScript.For(_shell.Workspace, _sql);
        Changed(nameof(Query));
    }

    private void Measured(Run run, RunSample sample)
    {
        Rows = Fmt.Count(sample.RowsFound);
        Rate = Fmt.Count(sample.RowsPerSecond);
        Memory = Fmt.Mb(sample.MemoryMb);
        Time = Fmt.Seconds(sample.At);
        TimeUnit = Fmt.SecondsUnit(sample.At);
        Status = $"Running… {Fmt.Plural(sample.RowsFound, "row", "rows")} so far";
        RatePoints = run.Samples.Select(point => new Point(point.At.TotalSeconds, point.RowsPerSecond)).ToList();
        MemoryPoints = run.Samples.Select(point => new Point(point.At.TotalSeconds, point.MemoryMb)).ToList();
    }

    private void Show(RunResult result)
    {
        var run = result.Run;
        var found = Fmt.Plural(run.RowsFound, "row", "rows");
        Rows = Fmt.Count(run.RowsFound);
        Rate = run.Elapsed.TotalSeconds > 0 ? Fmt.Count(run.RowsPerSecond) : "–";
        Memory = Fmt.Mb(run.PeakMemoryMb);
        MemorySub = $"Peak, above the app's own {Fmt.Mb(run.BaselineMb)} MB";
        Time = Fmt.Seconds(run.Elapsed);
        TimeUnit = Fmt.SecondsUnit(run.Elapsed);
        switch (run.State)
        {
            case RunState.Done:
                Status = $"{found} found in {Fmt.Duration(run.Elapsed)}";
                State = "done";
                RowsSub = "All written to a CSV file";
                TimeSub = $"{run.Engine}, {(run.CoresUsed == 1 ? "1 core" : $"{run.CoresUsed} cores")}";
                break;
            case RunState.Cancelled:
                Status = $"Stopped after {Fmt.Duration(run.Elapsed)}, with {found} found";
                State = "stopped";
                RowsSub = "Before it was stopped";
                TimeSub = "Stopped";
                break;
            default:
                Status = "The run failed";
                State = "failed";
                RowsSub = "Before it failed";
                TimeSub = "Failed";
                _shell.Fail(run.Problem ?? "The run failed.");
                break;
        }
        _resultPath = result.ResultPath;
        Columns = result.Columns;
        FirstRows = result.FirstRows;
        TableNote = run.RowsFound > result.FirstRows.Count
            ? $"First {Fmt.Count(result.FirstRows.Count)} of {found}"
            : run.RowsFound == 0 ? "No row matches" : found;
        History.Clear();
        foreach (var earlier in _runs.History.Take(20)) History.Add(new RunRow(earlier, chosen => _shell.Reuse(chosen.Sql)));
        Changed(nameof(HasHistory));
        RefreshTab();
    }

    private void SetTab(int tab)
    {
        Tab = tab;
        RefreshTab();
    }

    private void RefreshTab()
    {
        Pick.Sync(Tabs,
        [
            ("Result", Tab == 0, () => SetTab(0)),
            ("The query", Tab == 1, () => SetTab(1)),
            ("The same in Python", Tab == 2, () => SetTab(2)),
        ]);
        Changed(nameof(ShowGrid), nameof(ShowEmpty), nameof(CanSave));
    }

    private void SaveCsv()
    {
        var dialog = new SaveFileDialog { Title = "Save the result", Filter = "CSV file|*.csv", FileName = "result.csv" };
        if (dialog.ShowDialog() != true) return;
        try
        {
            File.Copy(_resultPath!, dialog.FileName, overwrite: true);
        }
        catch (Exception problem) when (problem is IOException or UnauthorizedAccessException)
        {
            _shell.Fail($"The file could not be saved: {problem.Message}");
        }
    }
}
