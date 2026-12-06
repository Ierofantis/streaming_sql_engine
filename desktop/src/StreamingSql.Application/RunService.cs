using System.Diagnostics;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Domain.Querying;
using StreamingSql.Domain.Runs;

namespace StreamingSql.Application;

/// <summary>A run that has ended, with what there is to show of it.</summary>
public sealed record RunResult(Run Run, IReadOnlyList<string> Columns, IReadOnlyList<string?[]> FirstRows, string? ResultPath);

/// <summary>Step three: run the query and measure it while it runs.</summary>
public sealed class RunService(IQueryEngine engine, IResultFiles results, IMemoryProbe memory)
{
    /// <summary>How many rows of a result are kept to look at. All of them go to the result file.</summary>
    public const int RowsShown = 300;

    private static readonly TimeSpan Beat = TimeSpan.FromMilliseconds(200);

    private readonly List<Run> _history = [];

    /// <summary>The cores of this computer, and how many the app proposes to use.</summary>
    public Cores ProposedCores { get; } = Cores.Propose(Environment.ProcessorCount);

    public IReadOnlyList<Run> History => _history;

    /// <summary>
    /// Runs the query over the workspace's files. A query that cannot run on them is
    /// refused before anything starts. Once started, the run always ends as done,
    /// failed or cancelled, and is kept in the history.
    /// </summary>
    public async Task<RunResult> RunAsync(Workspace workspace, string sql, int cores, Action<Run, RunSample> onMeasure, CancellationToken cancel)
    {
        var use = Cores.Of(cores, ProposedCores.Available);
        var plan = QueryPlanner.Plan(sql, workspace.Shapes);
        var tables = plan.Tables
            .Select(name => (workspace.Find(name) ?? throw new DomainException($"There is no file named {name}.")).Rows)
            .ToList();
        var columns = plan.Output.Select(column => column.Name).ToList();

        GC.Collect();
        var run = new Run(sql, DateTime.Now, memory.UsedMb());
        _history.Insert(0, run);
        var clock = Stopwatch.StartNew();
        var file = results.Create(columns);
        var sink = new Sink(file);
        try
        {
            var work = Task.Run(() => engine.Execute(plan, tables, sink, use.Count, cancel), CancellationToken.None);
            while (await Task.WhenAny(work, Task.Delay(Beat, CancellationToken.None)) != work)
                onMeasure(run, run.Measure(clock.Elapsed, sink.Rows, memory.UsedMb()));
            var ran = await work;
            onMeasure(run, run.Measure(clock.Elapsed, ran.RowsFound, memory.UsedMb()));
            run.Finish(clock.Elapsed, ran.RowsFound, ran.Engine, ran.Cores);
        }
        catch (OperationCanceledException)
        {
            run.Cancel(clock.Elapsed);
        }
        catch (Exception problem)
        {
            run.Fail(clock.Elapsed, problem is DomainException or IOException ? problem.Message : $"The run stopped: {problem.Message}");
        }
        finally
        {
            file.Dispose();
        }
        return new RunResult(run, columns, sink.FirstRows, run.State == RunState.Done ? file.Path : null);
    }

    private sealed class Sink(IResultFile file) : IRowSink
    {
        private long _rows;
        private readonly List<string?[]> _first = new(RowsShown);

        public long Rows => Interlocked.Read(ref _rows);

        public IReadOnlyList<string?[]> FirstRows => _first;

        public void Write(string?[] row)
        {
            file.Write(row);
            if (_first.Count < RowsShown) _first.Add(row);
            Interlocked.Increment(ref _rows);
        }
    }
}
