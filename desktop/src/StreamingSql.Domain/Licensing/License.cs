using System.Globalization;

namespace StreamingSql.Domain.Licensing;

/// <summary>
/// The right to ask questions in plain language, given to one holder, for good
/// or until a day. Everything else in the app works without one.
/// </summary>
public sealed record License
{
    public string Holder { get; }
    /// <summary>The last day the license holds; null when it never runs out.</summary>
    public DateOnly? Expires { get; }

    public License(string holder, DateOnly? expires)
    {
        holder = holder.Trim();
        if (holder.Length == 0) throw new Common.DomainException("A license names its holder.");
        if (holder.Contains('\n') || holder.Contains('\r')) throw new Common.DomainException("The holder's name is one line.");
        Holder = holder;
        Expires = expires;
    }

    public bool HoldsOn(DateOnly day) => Expires is not { } last || day <= last;

    public string Describe() => Expires is { } last
        ? $"Licensed to {Holder} until {last.ToString("d MMMM yyyy", CultureInfo.InvariantCulture)}"
        : $"Licensed to {Holder}";
}
