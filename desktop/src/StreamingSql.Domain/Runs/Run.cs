using StreamingSql.Domain.Common;

namespace StreamingSql.Domain.Runs;

public enum RunState { Running, Done, Failed, Cancelled }

/// <summary>What a run looked like at one moment.</summary>
public sealed record RunSample(TimeSpan At, long RowsFound, double RowsPerSecond, double MemoryMb);

/// <summary>
/// One execution of a query, from start to its end: the rows it found, how fast,
/// and how much memory it took along the way. Once it has ended it no longer changes.
/// </summary>
public sealed class Run
{
    private readonly List<RunSample> _samples = [];

    public Guid Id { get; } = Guid.NewGuid();
    public string Sql { get; }
    public DateTime StartedAt { get; }
    /// <summary>Memory in use just before the run began; the run's own use is measured from here.</summary>
    public double BaselineMb { get; }
    public RunState State { get; private set; } = RunState.Running;
    public long RowsFound { get; private set; }
    public TimeSpan Elapsed { get; private set; }
    public string? Problem { get; private set; }
    /// <summary>The engine that did the work and the cores it used; known once the run has ended well.</summary>
    public string? Engine { get; private set; }
    public int CoresUsed { get; private set; }
    public IReadOnlyList<RunSample> Samples => _samples;

    public Run(string sql, DateTime startedAt, double baselineMb)
    {
        if (string.IsNullOrWhiteSpace(sql)) throw new DomainException("There is no query to run.");
        Sql = sql.Trim();
        StartedAt = startedAt;
        BaselineMb = baselineMb;
    }

    public double PeakMemoryMb => _samples.Count == 0 ? 0 : _samples.Max(sample => sample.MemoryMb);

    public double RowsPerSecond => Elapsed.TotalSeconds > 0 ? RowsFound / Elapsed.TotalSeconds : 0;

    /// <summary>Notes a measurement. The speed is worked out from the measurement before it.</summary>
    public RunSample Measure(TimeSpan at, long rowsFound, double memoryNowMb)
    {
        if (State != RunState.Running) throw new DomainException("This run has already ended.");
        var before = _samples.Count > 0 ? _samples[^1] : new RunSample(TimeSpan.Zero, 0, 0, 0);
        var seconds = (at - before.At).TotalSeconds;
        var rate = seconds > 0 ? Math.Max(0, rowsFound - before.RowsFound) / seconds : before.RowsPerSecond;
        var sample = new RunSample(at, rowsFound, rate, Math.Max(0, memoryNowMb - BaselineMb));
        _samples.Add(sample);
        RowsFound = rowsFound;
        Elapsed = at;
        return sample;
    }

    public void Finish(TimeSpan elapsed, long rowsFound, string engine, int coresUsed)
    {
        End(RunState.Done, elapsed, rowsFound, null);
        Engine = engine;
        CoresUsed = coresUsed;
    }

    public void Fail(TimeSpan elapsed, string problem) => End(RunState.Failed, elapsed, RowsFound, problem);

    public void Cancel(TimeSpan elapsed) => End(RunState.Cancelled, elapsed, RowsFound, null);

    private void End(RunState state, TimeSpan elapsed, long rowsFound, string? problem)
    {
        if (State != RunState.Running) throw new DomainException("This run has already ended.");
        State = state;
        Elapsed = elapsed;
        RowsFound = rowsFound;
        Problem = problem;
    }
}
