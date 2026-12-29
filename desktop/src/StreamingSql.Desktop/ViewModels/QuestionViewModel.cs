using System.Collections.ObjectModel;
using System.Windows.Input;
using System.Windows.Threading;
using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Domain.Questions;
using TestKind = StreamingSql.Domain.Questions.Test;

namespace StreamingSql.Desktop.ViewModels;

/// <summary>A column in a drop-down list, shown with its file's name.</summary>
public sealed record ColumnOption(ColumnRef Ref, string Label)
{
    public override string ToString() => Label;
}

/// <summary>"Match the files on": one line per file after the first.</summary>
public sealed class LinkRow : Observable
{
    private readonly Action<LinkRow> _changed;
    private ColumnOption? _left;
    private ColumnOption? _right;

    public LinkRow(IReadOnlyList<ColumnOption> left, IReadOnlyList<ColumnOption> right, Link link, Action<LinkRow> changed)
    {
        LeftOptions = left;
        RightOptions = right;
        _left = left.FirstOrDefault(option => option.Ref.Equals(link.Left));
        _right = right.FirstOrDefault(option => option.Ref.Equals(link.Right));
        _changed = changed;
    }

    public IReadOnlyList<ColumnOption> LeftOptions { get; }
    public IReadOnlyList<ColumnOption> RightOptions { get; }

    public ColumnOption? Left
    {
        get => _left;
        set { if (value is not null && Set(ref _left, value)) _changed(this); }
    }

    public ColumnOption? Right
    {
        get => _right;
        set { if (value is not null && Set(ref _right, value)) _changed(this); }
    }
}

/// <summary>"Only rows where": one test.</summary>
public sealed class ConditionRow : Observable
{
    public static readonly IReadOnlyList<Choice<Test>> Tests =
    [
        new(TestKind.Same, "is the same as"), new(TestKind.Differs, "differs from"), new(TestKind.Greater, "is greater than"),
        new(TestKind.Less, "is less than"), new(TestKind.AtLeast, "is at least"), new(TestKind.AtMost, "is at most"),
        new(TestKind.Contains, "contains"), new(TestKind.Lacks, "does not contain"),
        new(TestKind.StartsWith, "starts with"), new(TestKind.EndsWith, "ends with"),
        new(TestKind.Empty, "is empty"), new(TestKind.Filled, "is not empty"),
    ];

    public static readonly IReadOnlyList<Choice<bool>> Againsts = [new(false, "this value"), new(true, "the column")];

    private readonly Action<ConditionRow> _changed;
    private ColumnOption _subject;
    private Choice<Test> _test;
    private Choice<bool> _against;
    private ColumnOption _other;
    private string _value;

    public ConditionRow(IReadOnlyList<ColumnOption> columns, Condition condition, Action<ConditionRow> changed, Action<ConditionRow> remove)
    {
        Columns = columns;
        _subject = columns.First(option => option.Ref.Equals(condition.Subject));
        _test = Tests.First(choice => choice.Value == condition.Test);
        _against = Againsts[condition.WithColumn ? 1 : 0];
        _other = columns.FirstOrDefault(option => option.Ref.Equals(condition.Other)) ?? columns[^1];
        _value = condition.Value;
        _changed = changed;
        Remove = new Command(() => remove(this));
    }

    public IReadOnlyList<ColumnOption> Columns { get; }
    public IReadOnlyList<Choice<Test>> TestChoices => Tests;
    public IReadOnlyList<Choice<bool>> AgainstChoices => Againsts;
    public ICommand Remove { get; }

    public ColumnOption Subject
    {
        get => _subject;
        set { if (value is not null && Set(ref _subject, value)) _changed(this); }
    }

    public Choice<Test> Test
    {
        get => _test;
        set
        {
            if (value is null || !Set(ref _test, value)) return;
            Changed(nameof(ShowAgainst), nameof(ShowValue), nameof(ShowOther), nameof(SearchesText));
            _changed(this);
        }
    }

    public Choice<bool> Against
    {
        get => _against;
        set
        {
            if (value is null || !Set(ref _against, value)) return;
            Changed(nameof(ShowValue), nameof(ShowOther));
            _changed(this);
        }
    }

    public ColumnOption Other
    {
        get => _other;
        set { if (value is not null && Set(ref _other, value)) _changed(this); }
    }

    public string Value
    {
        get => _value;
        set { if (Set(ref _value, value)) _changed(this); }
    }

    private bool NeedsOperand => _test.Value is not (TestKind.Empty or TestKind.Filled);
    public bool SearchesText => Condition.Searches(_test.Value);
    public bool ShowAgainst => NeedsOperand && !SearchesText;
    public bool ShowValue => NeedsOperand && !ShowOther;
    public bool ShowOther => ShowAgainst && _against.Value;

    public Condition ToCondition() => new(_subject.Ref, _test.Value, ShowOther, ShowOther ? _other.Ref : null, _value);
}

/// <summary>"Columns in the result": the columns of one file.</summary>
public sealed class ColumnGroup(string table)
{
    public string Table { get; } = table;
    public ObservableCollection<Pick> Columns { get; } = [];
}

/// <summary>Step two: what to find, described in words or picked with buttons.</summary>
public sealed class QuestionViewModel : Observable
{
    private readonly ShellViewModel _shell;
    private readonly QuestionService _questions;
    private readonly DispatcherTimer _checkSoon;
    private Comparison? _comparison;
    private string _signature = "\0";
    private bool _askPane;
    private string _lead = "";
    private string _question = "";
    private bool _isAsking;
    private string _keyText = "";
    private string _sql = "";
    private string _sqlSource = "";
    private string _sqlNote = "";
    private bool _sqlOk;
    private string _licenseText = "";
    private bool _writing;
    private Choice<bool> _missingMode = MissingModeChoices[0];
    private Choice<bool> _anyMode = AnyModeChoices[0];

    public QuestionViewModel(ShellViewModel shell, QuestionService questions)
    {
        _shell = shell;
        _questions = questions;
        _askPane = AskInWordsOffered && questions.CanAsk;
        _checkSoon = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(250) };
        _checkSoon.Tick += (_, _) => Check();
        Ask = new Command(() => _ = AskAsync(), () => !IsAsking && Question.Trim().Length > 0);
        SaveKey = new Command(UseKey, () => KeyText.Trim().Length > 0);
        Activate = new Command(UseLicense, () => LicenseText.Trim().Length > 0);
        AddCondition = new Command(() =>
        {
            var condition = _comparison!.AddCondition();
            Conditions.Add(Row(condition));
            Written();
        });
        Run = new Command(() => _shell.Run(Sql), () => SqlOk && !_shell.Result.IsRunning);
        Back = new Command(() => _shell.Go(1));
        SetPane();
    }

    public static IReadOnlyList<Choice<bool>> MissingModeChoices { get; } = [new(false, "all of them"), new(true, "at least one of them")];
    public static IReadOnlyList<Choice<bool>> AnyModeChoices { get; } = [new(false, "every condition holds"), new(true, "any condition holds")];

    public ObservableCollection<Pick> Panes { get; } = [];
    public ObservableCollection<Pick> Examples { get; } = [];
    public ObservableCollection<LinkRow> Links { get; } = [];
    public ObservableCollection<Pick> Mains { get; } = [];
    public ObservableCollection<Pick> Kinds { get; } = [];
    public ObservableCollection<Pick> MissingFrom { get; } = [];
    public ObservableCollection<Pick> Ideas { get; } = [];
    public ObservableCollection<ConditionRow> Conditions { get; } = [];
    public ObservableCollection<ColumnGroup> ColumnGroups { get; } = [];
    public ICommand Ask { get; }
    public ICommand SaveKey { get; }
    public ICommand Activate { get; }
    public ShellViewModel Shell => _shell;
    public ICommand AddCondition { get; }
    public ICommand Run { get; }
    public ICommand Back { get; }

    public string Lead { get => _lead; private set => Set(ref _lead, value); }

    // ------------------------------------------------------------ in words

    /// <summary>
    /// Asking in plain language is switched off for now, so the step shows one way
    /// to put a question. Everything behind it (license, model, prompt) is kept; set this to true to offer it again.
    /// </summary>
    public static readonly bool AskInWordsOffered = false;
    public bool ShowPanes => AskInWordsOffered;
    public bool IsAskPane => _askPane;
    public bool IsBuildPane => !_askPane;
    public bool CanAsk => _questions.CanAsk;
    public bool ShowAsk => _askPane && CanAsk;
    public bool IsLicensed => _questions.License is not null;
    public bool ShowLicense => _askPane && !IsLicensed;
    public bool ShowKey => _askPane && IsLicensed && !CanAsk;
    public string LicenseLead => _questions.LicenseProblem ?? "";
    public string AskNote => $"{_questions.License?.Describe()}. Written by {_questions.Model}. Only your question and the names of your columns are sent, never a row of your files.";
    public string LicenseText { get => _licenseText; set => Set(ref _licenseText, value); }
    public string AskLabel => IsAsking ? "Writing…" : "Write the query";

    public string Question { get => _question; set => Set(ref _question, value); }
    public string KeyText { get => _keyText; set => Set(ref _keyText, value); }

    public bool IsAsking
    {
        get => _isAsking;
        private set
        {
            Set(ref _isAsking, value);
            Changed(nameof(AskLabel));
        }
    }

    // --------------------------------------------------------- with buttons

    public bool HasSeveral => (_comparison?.Tables.Count ?? 0) > 1;
    public bool ShowMissingFrom => _comparison is { Show: RowChoice.MissingFromOthers, Tables.Count: > 2 };
    public bool ShowMissingMode => ShowMissingFrom && _comparison!.MissingFrom.Count > 1;
    public bool HasIdeas => Ideas.Count > 0;
    public bool ShowAnyMode => Conditions.Count > 1;
    public IReadOnlyList<Choice<bool>> MissingModes => MissingModeChoices;
    public IReadOnlyList<Choice<bool>> AnyModes => AnyModeChoices;

    public Choice<bool> MissingMode
    {
        get => _missingMode;
        set
        {
            if (value is null || !Set(ref _missingMode, value)) return;
            _comparison!.MissingFromAnyOf(value.Value);
            Written();
        }
    }

    public Choice<bool> AnyMode
    {
        get => _anyMode;
        set
        {
            if (value is null || !Set(ref _anyMode, value)) return;
            _comparison!.KeepRowWhenAny(value.Value);
            Written();
        }
    }

    // ------------------------------------------------------------ the query

    public string Sql
    {
        get => _sql;
        set
        {
            if (!Set(ref _sql, value)) return;
            if (_writing) return;
            SqlSource = "Edited by hand";
            SqlOk = false;
            SqlNote = "Checking…";
            _checkSoon.Stop();
            _checkSoon.Start();
        }
    }

    public string SqlSource { get => _sqlSource; private set => Set(ref _sqlSource, value); }
    public string SqlNote { get => _sqlNote; private set => Set(ref _sqlNote, value); }

    public bool SqlOk
    {
        get => _sqlOk;
        private set
        {
            Set(ref _sqlOk, value);
            CommandManager.InvalidateRequerySuggested();
        }
    }

    // -------------------------------------------------------------- actions

    /// <summary>Called on arriving at the step. Files that changed since last time start the question afresh.</summary>
    public void Enter()
    {
        var workspace = _shell.Workspace;
        if (workspace.Signature == _signature && _comparison is not null) return;
        _signature = workspace.Signature;
        _comparison = _questions.Begin(workspace);
        _missingMode = MissingModeChoices[0];
        _anyMode = AnyModeChoices[0];
        Changed(nameof(MissingMode), nameof(AnyMode));

        var names = workspace.Files.Select(file => file.Name.Value).ToList();
        Lead = names.Count == 1
            ? $"You are working with {names[0]}. Say which of its rows you want."
            : $"You are working with {string.Join(", ", names.Take(names.Count - 1))} and {names[^1]}. Say how they belong together and which rows you want.";

        var tables = _comparison.Tables;
        Links.Clear();
        for (var index = 1; index < tables.Count; index++)
        {
            var left = Options(tables.Take(index));
            var right = Options([tables[index]]);
            Links.Add(new LinkRow(left, right, _comparison.Links[index - 1], row =>
            {
                try { _comparison.LinkOn(new Link(row.Left!.Ref, row.Right!.Ref)); }
                catch (DomainException problem) { _shell.Fail(problem.Message); }
                Written();
            }));
        }
        Conditions.Clear();
        Question = "";
        Pick.Sync(Examples, _questions.Examples(_comparison).Select(text => (text, false, (Action)(() => Question = text))));
        Written();
    }

    /// <summary>Puts a query in the box as if typed, as when an earlier run is taken up again.</summary>
    public void TakeByHand(string sql)
    {
        Sql = sql;
        Check();
    }

    private async Task AskAsync()
    {
        IsAsking = true;
        try
        {
            var answer = await _questions.AskAsync(_shell.Workspace, Question);
            Write(answer.Sql, $"Written by {_questions.Model} from your words");
            if (answer.Problem is not null)
                _shell.Fail($"The query that was written does not run yet: {answer.Problem} Correct it below, or describe what you want differently.");
        }
        catch (DomainException problem)
        {
            _shell.Fail(problem.Message);
        }
        IsAsking = false;
        CommandManager.InvalidateRequerySuggested();
    }

    private void UseLicense()
    {
        try
        {
            _questions.Activate(LicenseText);
            LicenseText = "";
            Changed(nameof(IsLicensed), nameof(ShowLicense), nameof(CanAsk), nameof(ShowAsk), nameof(ShowKey), nameof(AskNote), nameof(LicenseLead));
        }
        catch (DomainException problem)
        {
            _shell.Fail(problem.Message);
        }
        catch (Exception problem) when (problem is IOException or UnauthorizedAccessException)
        {
            _shell.Fail($"The license could not be saved: {problem.Message}");
        }
    }

    private void UseKey()
    {
        try
        {
            _questions.UseKey(KeyText);
            KeyText = "";
            Changed(nameof(CanAsk), nameof(ShowAsk), nameof(ShowKey), nameof(AskNote));
        }
        catch (Exception problem) when (problem is DomainException or IOException or UnauthorizedAccessException)
        {
            _shell.Fail($"The key could not be saved: {problem.Message}");
        }
    }

    private void SetPane()
    {
        Pick.Sync(Panes,
        [
            ("Describe it in words", _askPane, () => { _askPane = true; SetPane(); }),
            ("Pick with buttons", !_askPane, () => { _askPane = false; SetPane(); }),
        ]);
        Changed(nameof(IsAskPane), nameof(IsBuildPane), nameof(ShowAsk), nameof(ShowKey), nameof(ShowLicense));
    }

    public void ShowButtons()
    {
        _askPane = false;
        SetPane();
    }

    /// <summary>A choice was made: bring the buttons up to date and write the query the choices amount to.</summary>
    private void Written()
    {
        var comparison = _comparison!;
        var tables = comparison.Tables;
        var main = comparison.Main;
        var others = tables.Select(table => table.Name).Where(name => !name.Equals(main)).ToList();

        Pick.Sync(Mains, tables.Select(table => (table.Name.Value, table.Name.Equals(main), (Action)(() =>
        {
            comparison.ChooseMain(table.Name);
            Written();
        }))));

        (RowChoice Choice, string Label)[] kinds =
        [
            (RowChoice.InEveryFile, tables.Count == 2 ? "Rows found in both files" : "Rows found in every file"),
            (RowChoice.AllOfMain, $"Every row of {main}, with what matches"),
            (RowChoice.MissingFromOthers, tables.Count == 2 ? $"Rows of {main} missing from {others[0]}" : $"Rows of {main} missing from…"),
        ];
        Pick.Sync(Kinds, tables.Count < 2 ? [] : kinds.Select(kind => (kind.Label, comparison.Show == kind.Choice, (Action)(() =>
        {
            comparison.ShowRows(kind.Choice);
            Written();
        }))));

        Pick.Sync(MissingFrom, others.Select(name => (name.Value, comparison.MissingFrom.Contains(name), (Action)(() =>
        {
            comparison.ToggleMissingFrom(name);
            Written();
        }))));

        Pick.Sync(Ideas, comparison.LookAlikes.Where(pair => !comparison.IsCompared(pair)).Select(pair => (
            tables.Count > 2
                ? $"{pair.A.Table}'s {pair.A.Column} differs from {pair.B.Table}'s {pair.B.Column}"
                : $"{pair.A.Column} differs from {pair.B.Table}'s {pair.B.Column}",
            false,
            (Action)(() =>
            {
                comparison.CompareColumns(pair);
                Conditions.Add(Row(comparison.Conditions[^1]));
                Written();
            }))));

        while (ColumnGroups.Count > tables.Count) ColumnGroups.RemoveAt(ColumnGroups.Count - 1);
        for (var at = 0; at < tables.Count; at++)
        {
            var table = tables[at];
            if (at == ColumnGroups.Count || ColumnGroups[at].Table != table.Name.Value)
            {
                if (at < ColumnGroups.Count) ColumnGroups[at] = new ColumnGroup(table.Name.Value);
                else ColumnGroups.Add(new ColumnGroup(table.Name.Value));
            }
            Pick.Sync(ColumnGroups[at].Columns, table.Columns.Select(column =>
            {
                var reference = new ColumnRef(table.Name, column);
                return (column, comparison.Columns.Contains(reference), (Action)(() =>
                {
                    comparison.ToggleColumn(reference);
                    Written();
                }));
            }));
        }

        Changed(nameof(HasSeveral), nameof(ShowMissingFrom), nameof(ShowMissingMode), nameof(HasIdeas), nameof(ShowAnyMode));
        Write(comparison.ToSql(), "Written from your choices");
    }

    private void Write(string sql, string source)
    {
        _writing = true;
        Sql = sql;
        _writing = false;
        SqlSource = source;
        Check();
    }

    private void Check()
    {
        _checkSoon.Stop();
        var check = _questions.Check(_shell.Workspace, Sql);
        SqlOk = check.Ok;
        SqlNote = check.Message;
    }

    private ConditionRow Row(Condition condition) => new(
        Options(_comparison!.Tables),
        condition,
        row =>
        {
            _comparison.ChangeCondition(Conditions.IndexOf(row), row.ToCondition());
            Written();
        },
        row =>
        {
            _comparison.RemoveCondition(Conditions.IndexOf(row));
            Conditions.Remove(row);
            Written();
        });

    private static List<ColumnOption> Options(IEnumerable<TableShape> tables) =>
        tables.SelectMany(table => table.Columns.Select(column => new ColumnOption(new ColumnRef(table.Name, column), $"{table.Name} · {column}"))).ToList();
}
