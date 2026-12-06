using StreamingSql.Domain.Common;

namespace StreamingSql.Domain.Runs;

/// <summary>
/// How many of the computer's cores a run may use. More cores read the first
/// file faster; they do not change what is found or how much memory it takes.
/// </summary>
public sealed record Cores
{
    public int Count { get; }
    public int Available { get; }

    private Cores(int count, int available)
    {
        Count = count;
        Available = available;
    }

    public static Cores Of(int count, int available)
    {
        if (available < 1) throw new DomainException("A computer has at least one core.");
        if (count < 1 || count > available) throw new DomainException($"Choose between 1 and {available} cores.");
        return new Cores(count, available);
    }

    /// <summary>
    /// What the app proposes: every core but one, so that the computer stays
    /// responsive while a long run is under way. With one or two cores, all of them.
    /// </summary>
    public static Cores Propose(int available) => Of(available <= 2 ? Math.Max(1, available) : available - 1, Math.Max(1, available));

    public bool IsProposed => Count == Propose(Available).Count;

    public override string ToString() => Count == 1 ? "1 core" : $"{Count} cores";
}
