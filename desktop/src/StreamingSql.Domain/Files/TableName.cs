using System.Text;
using System.Text.RegularExpressions;
using StreamingSql.Domain.Common;

namespace StreamingSql.Domain.Files;

/// <summary>
/// The name a file goes by in a question: a plain word that can be written in a query.
/// Two names that differ only in upper and lower case are the same name.
/// </summary>
public sealed partial record TableName
{
    private static readonly HashSet<string> Reserved = new(StringComparer.OrdinalIgnoreCase)
    {
        "select", "from", "join", "left", "inner", "outer", "on", "where", "and", "or", "not", "in", "is", "null", "as",
    };

    public string Value { get; }

    private TableName(string value) => Value = value;

    public static TableName Of(string? text) =>
        Problem(text) is { } problem ? throw new DomainException(problem) : new TableName(text!.Trim());

    /// <summary>Why the text cannot be a table name, or null when it can.</summary>
    public static string? Problem(string? text)
    {
        var name = text?.Trim() ?? "";
        if (name.Length == 0) return "Give the file a name.";
        if (!Plain().IsMatch(name)) return "Use letters, digits and _ only, starting with a letter.";
        if (Reserved.Contains(name)) return $"\"{name}\" is a word of the query language. Choose another name.";
        return null;
    }

    /// <summary>A name made from a file's name, different from the ones already taken.</summary>
    public static TableName ForFile(string path, IEnumerable<TableName> taken)
    {
        var stem = System.IO.Path.GetFileNameWithoutExtension(path).ToLowerInvariant();
        var word = new StringBuilder();
        foreach (var c in stem)
        {
            if (c is >= 'a' and <= 'z' or >= '0' and <= '9') word.Append(c);
            else if (word.Length > 0 && word[^1] != '_') word.Append('_');
        }
        var name = word.ToString().Trim('_');
        if (name.Length == 0) name = "file";
        if (char.IsDigit(name[0])) name = "t_" + name;
        if (Reserved.Contains(name)) name += "_file";
        if (name.Length > 40) name = name[..40].TrimEnd('_');

        var used = taken.ToHashSet();
        var candidate = new TableName(name);
        for (var n = 2; used.Contains(candidate); n++) candidate = new TableName($"{name}_{n}");
        return candidate;
    }

    public bool Equals(TableName? other) =>
        other is not null && string.Equals(Value, other.Value, StringComparison.OrdinalIgnoreCase);

    public override int GetHashCode() => StringComparer.OrdinalIgnoreCase.GetHashCode(Value);

    public override string ToString() => Value;

    [GeneratedRegex("^[A-Za-z][A-Za-z0-9_]*$")]
    private static partial Regex Plain();
}
