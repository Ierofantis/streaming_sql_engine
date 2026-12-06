using System.Collections.ObjectModel;
using System.Windows.Input;
using StreamingSql.Application;
using StreamingSql.Domain.Files;

namespace StreamingSql.Desktop.ViewModels;

/// <summary>The window: three steps, a guide beside them, and one place for bad news.</summary>
public sealed class ShellViewModel : Observable
{
    private static readonly string[] Titles = ["Files", "Question", "Result"];

    private readonly WorkspaceService _workspaces;
    private int _step = 1;
    private Choice<int> _cores;

    public IReadOnlyList<Choice<int>> CoreChoices { get; }
    public string CoresHint { get; }
    /// <summary>The cores the next run may use; the same choice on the question and the result step.</summary>
    public Choice<int> Cores
    {
        get => _cores;
        set
        {
            if (value is not null) Set(ref _cores, value);
        }
    }
    private bool _guideOpen;
    private string? _banner;

    public ShellViewModel(WorkspaceService workspaces, QuestionService questions, RunService runs)
    {
        _workspaces = workspaces;
        Files = new FilesViewModel(this, workspaces);
        Question = new QuestionViewModel(this, questions);
        Result = new ResultViewModel(this, runs);
        var proposed = runs.ProposedCores;
        CoreChoices = Enumerable.Range(1, proposed.Available).Select(count => new Choice<int>(count,
            (count == 1 ? "1 core" : $"{count} cores") + (count == proposed.Count ? " · proposed" : count == proposed.Available ? " · all" : ""))).ToList();
        _cores = CoreChoices[proposed.Count - 1];
        CoresHint = proposed.Available <= 2
            ? "How many cores a run may use."
            : $"How many of this computer's {proposed.Available} cores a run may use. More cores read the first file faster. {proposed.Count} is proposed: it leaves one free, so the computer stays responsive during a long run.";
        Guide = new GuideViewModel(this);
        for (var number = 1; number <= 3; number++)
        {
            var step = number;
            Steps.Add(Pick.Step(step, Titles[step - 1], () => Go(step)));
        }
        Steps[0].Turn(true);
        DismissBanner = new Command(() => Banner = null);
        ToggleGuide = new Command(() =>
        {
            GuideOpen = !GuideOpen;
            if (GuideOpen) Guide.Refresh();
        });
    }

    public FilesViewModel Files { get; }
    public QuestionViewModel Question { get; }
    public ResultViewModel Result { get; }
    public GuideViewModel Guide { get; }
    public ObservableCollection<Pick> Steps { get; } = [];
    public ICommand DismissBanner { get; }
    public ICommand ToggleGuide { get; }

    public Workspace Workspace => _workspaces.Workspace;

    public int Step
    {
        get => _step;
        private set
        {
            if (!Set(ref _step, value)) return;
            Changed(nameof(IsFiles), nameof(IsQuestion), nameof(IsResult), nameof(Title));
        }
    }

    public bool GuideOpen
    {
        get => _guideOpen;
        private set
        {
            if (!Set(ref _guideOpen, value)) return;
            for (var at = 0; at < Steps.Count; at++) Steps[at].Turn(!value && at == Step - 1);
            Changed(nameof(IsFiles), nameof(IsQuestion), nameof(IsResult), nameof(Title), nameof(GuideLabel));
        }
    }

    public bool IsFiles => !GuideOpen && Step == 1;
    public bool IsQuestion => !GuideOpen && Step == 2;
    public bool IsResult => !GuideOpen && Step == 3;
    public string GuideLabel => GuideOpen ? "Back to the app" : "Do it in Python";
    public string Title => $"{(GuideOpen ? "Do it in Python" : Titles[Step - 1])} · Streaming SQL";

    public string? Banner
    {
        get => _banner;
        private set
        {
            Set(ref _banner, value);
            Changed(nameof(HasBanner));
        }
    }

    public bool HasBanner => !string.IsNullOrEmpty(Banner);

    /// <summary>Tells the person something went wrong, in one place, until they dismiss it or move on.</summary>
    public void Fail(string message) => Banner = message;

    public void Go(int step)
    {
        if (step > 1 && !Files.CanContinue)
        {
            Fail(Workspace.Files.Count == 0 ? "Add a file first." : "Give every file a name that can be used first.");
            step = 1;
        }
        else Banner = null;
        GuideOpen = false;
        Step = step;
        for (var at = 0; at < Steps.Count; at++) Steps[at].Turn(at == step - 1);
        if (step == 2) Question.Enter();
        if (step == 3) Result.Enter();
    }

    /// <summary>Runs the query on the result step.</summary>
    public void Run(string sql)
    {
        Go(3);
        if (Step == 3) _ = Result.RunAsync(sql);
    }

    /// <summary>Takes a query back to the question step, to change it.</summary>
    public void Reuse(string sql)
    {
        Go(2);
        if (Step == 2) Question.TakeByHand(sql);
    }
}
