using System.Globalization;
using System.Text.RegularExpressions;
using StreamingSql.Domain.Common;

namespace StreamingSql.Domain.Files;

/// <summary>
/// How many rows each sample file gets: any number the person likes, from a
/// thousand to a billion, written as they would say it ("25 million", "2.5m",
/// "500k", "3,000,000").
/// </summary>
public sealed partial record SampleSize
{
    public const int Smallest = 1_000;
    public const int Largest = 1_000_000_000;

    public int Rows { get; }

    private SampleSize(int rows) => Rows = rows;

    public static SampleSize Of(long rows) => rows switch
    {
        < Smallest => throw new DomainException($"Sample files have at least {Smallest:N0} rows."),
        > Largest => throw new DomainException("Sample files have at most a billion rows."),
        _ => new SampleSize((int)rows),
    };

    public static SampleSize Parse(string text)
    {
        var compact = Spaces().Replace(text, "").ToLowerInvariant().Replace("_", "");
        if (compact.Length == 0) throw new DomainException("Say how many rows, such as 25 million.");
        var match = Shape().Match(compact);
        if (!match.Success) throw new DomainException("Write the number of rows as 3,000,000, 500k or 25 million.");

        var digits = match.Groups["n"].Value;
        // 1,000,000 and 1.000.000 are both whole numbers; 2.5 and 2,5 are two and a half.
        if (Grouped().IsMatch(digits)) digits = digits.Replace(",", "").Replace(".", "");
        else digits = digits.Replace(',', '.');
        if (!decimal.TryParse(digits, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var number))
            throw new DomainException("Write the number of rows as 3,000,000, 500k or 25 million.");

        var times = match.Groups["u"].Value switch
        {
            "k" or "thousand" => 1_000m,
            "m" or "mil" or "million" or "millions" => 1_000_000m,
            "b" or "bn" or "billion" => 1_000_000_000m,
            _ => 1m,
        };
        var rows = number * times;
        if (rows > Largest) throw new DomainException("Sample files have at most a billion rows.");
        return Of((long)Math.Round(rows));
    }

    public override string ToString() => Rows.ToString("N0", CultureInfo.InvariantCulture);

    [GeneratedRegex(@"\s+")]
    private static partial Regex Spaces();

    [GeneratedRegex(@"^(?<n>\d[\d.,]*)(?<u>k|thousand|m|mil|millions?|bn?|billion)?(rows?)?(each)?$")]
    private static partial Regex Shape();

    [GeneratedRegex(@"^\d{1,3}([.,]\d{3})+$")]
    private static partial Regex Grouped();
}
