using System.Text.RegularExpressions;
using StreamingSql.Domain.Files;

namespace StreamingSql.Domain.Questions;

/// <summary>A column of one of the files.</summary>
public sealed record ColumnRef(TableName Table, string Column)
{
    public override string ToString() => $"{Table}.{SqlNames.Quote(Column)}";
}

/// <summary>Two columns that hold the same thing, so that rows of two files can be put side by side.</summary>
public sealed record Link(ColumnRef Left, ColumnRef Right);

/// <summary>Two columns that look like they describe the same thing and are worth comparing.</summary>
public sealed record LookAlike(ColumnRef A, ColumnRef B);

/// <summary>Which rows of the main file the person wants to see.</summary>
public enum RowChoice
{
    /// <summary>Rows that have a match in every file.</summary>
    InEveryFile,
    /// <summary>Every row of the main file, with whatever matches from the others.</summary>
    AllOfMain,
    /// <summary>Rows of the main file that are missing from other files.</summary>
    MissingFromOthers,
}

public enum Test { Same, Differs, Greater, Less, AtLeast, AtMost, Contains, Lacks, StartsWith, EndsWith, Empty, Filled }

/// <summary>One test a row has to pass: a column against a value, against another column, or for being empty.</summary>
public sealed record Condition(ColumnRef Subject, Test Test, bool WithColumn = false, ColumnRef? Other = null, string Value = "")
{
    public bool NeedsNothing => Test is Test.Empty or Test.Filled;

    /// <summary>A search inside the text, written with LIKE. It takes a value, not another column.</summary>
    public bool SearchesText => Searches(Test);

    public static bool Searches(Test test) => test is Test.Contains or Test.Lacks or Test.StartsWith or Test.EndsWith;
}

public static partial class SqlNames
{
    private static readonly HashSet<string> Words = new(StringComparer.OrdinalIgnoreCase)
    {
        "select", "from", "join", "left", "inner", "outer", "on", "where", "and", "or", "not", "in", "is", "null", "as",
    };

    /// <summary>A column name as it is written in a query: in backticks unless it is a plain word.</summary>
    public static string Quote(string name) =>
        Plain().IsMatch(name) && !Words.Contains(name) ? name : "`" + name.Replace("`", "``") + "`";

    /// <summary>A value as it is written in a query: numbers bare, anything else in single quotes.</summary>
    public static string Literal(string value) =>
        Number().IsMatch(value) ? value : "'" + value.Replace("'", "''") + "'";

    public static string Word(string text) => NotWord().Replace(text, "_").Trim('_');

    [GeneratedRegex("^[A-Za-z_][A-Za-z0-9_]*$")]
    private static partial Regex Plain();

    [GeneratedRegex(@"^-?\d+(\.\d+)?$")]
    private static partial Regex Number();

    [GeneratedRegex("[^A-Za-z0-9_]+")]
    private static partial Regex NotWord();
}
