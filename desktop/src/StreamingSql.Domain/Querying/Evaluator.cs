using System.Globalization;

namespace StreamingSql.Domain.Querying;

/// <summary>The cells in hand for one row of the result while it is being put together.</summary>
public interface IRow
{
    /// <summary>False for a table that found no match in a LEFT JOIN.</summary>
    bool Has(int table);

    /// <summary>The cell's text; null when the cell is empty.</summary>
    string? Cell(int table, int column);
}

/// <summary>
/// What the conditions of a query mean.
///
/// Every value in a file is text and an empty cell is NULL. A column compared
/// with a number is read as a number; two columns are compared as text. NULL
/// equals only NULL, and cannot be ordered: a row whose test would order a NULL,
/// or text against a number, does not pass. A test on a column of a table that
/// found no match does not pass either, except IS NULL, which holds.
/// </summary>
public static class Evaluator
{
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    public static bool Passes(Expr filter, IRow row)
    {
        var rejected = false;
        var value = Eval(filter, row, ref rejected);
        return !rejected && value.Truthy;
    }

    private enum Kind : byte { Null, Text, Number, Flag }

    private readonly struct Val
    {
        public Kind Kind { get; private init; }
        public string? Text { get; private init; }
        public double Number { get; private init; }
        public bool Flag { get; private init; }

        public static readonly Val Null = new() { Kind = Kind.Null };
        public static Val Of(string text) => new() { Kind = Kind.Text, Text = text };
        public static Val Of(double number) => new() { Kind = Kind.Number, Number = number };
        public static Val Of(bool flag) => new() { Kind = Kind.Flag, Flag = flag };

        public bool Truthy => Kind switch
        {
            Kind.Text => Text!.Length > 0,
            Kind.Number => Number != 0,
            Kind.Flag => Flag,
            _ => false,
        };
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    private static Val Eval(Expr expr, IRow row, ref bool rejected)
    {
        switch (expr)
        {
            case CellExpr cell:
                if (!row.Has(cell.Table)) { rejected = true; return Val.Null; }
                return row.Cell(cell.Table, cell.Column) is { Length: > 0 } content ? Val.Of(content) : Val.Null;
            case TextExpr text:
                return Val.Of(text.Value);
            case NumberExpr number:
                return Val.Of(number.Value);
            case CompareExpr compare:
            {
                var left = Eval(compare.Left, row, ref rejected);
                var right = Eval(compare.Right, row, ref rejected);
                if (rejected) return Val.Null;
                Coerce(ref left, ref right);
                if (compare.Op == CompareOp.Eq) return Val.Of(Same(left, right));
                if (compare.Op == CompareOp.Ne) return Val.Of(!Same(left, right));
                if (!Order(left, right, out var order)) { rejected = true; return Val.Null; }
                return Val.Of(compare.Op switch
                {
                    CompareOp.Lt => order < 0,
                    CompareOp.Gt => order > 0,
                    CompareOp.Le => order <= 0,
                    _ => order >= 0,
                });
            }
            case AndExpr and:
            {
                var left = Eval(and.Left, row, ref rejected);
                if (rejected || !left.Truthy) return Val.Of(false);
                return Val.Of(Eval(and.Right, row, ref rejected).Truthy && !rejected);
            }
            case OrExpr or:
            {
                var left = Eval(or.Left, row, ref rejected);
                if (rejected) return Val.Null;
                if (left.Truthy) return Val.Of(true);
                return Val.Of(Eval(or.Right, row, ref rejected).Truthy && !rejected);
            }
            case NotExpr not:
            {
                var inner = Eval(not.Inner, row, ref rejected);
                return rejected ? Val.Null : Val.Of(!inner.Truthy);
            }
            case IsNullExpr { Column: CellExpr cell }:
                return Val.Of(!row.Has(cell.Table) || string.IsNullOrEmpty(row.Cell(cell.Table, cell.Column)));
            case LikeExpr { Column: CellExpr cell } like:
                if (!row.Has(cell.Table)) { rejected = true; return Val.Null; }
                return Val.Of(row.Cell(cell.Table, cell.Column) is { Length: > 0 } tested && Like(tested, like.Pattern));
            case InExpr inside:
            {
                var needle = Eval(inside.Needle, row, ref rejected);
                if (rejected) return Val.Null;
                foreach (var option in inside.Options)
                {
                    var left = needle;
                    var right = Eval(option, row, ref rejected);
                    if (rejected) return Val.Null;
                    Coerce(ref left, ref right);
                    if (Same(left, right)) return Val.Of(true);
                }
                return Val.Of(false);
            }
            default:
                rejected = true;
                return Val.Null;
        }
    }

    /// <summary>
    /// SQL's LIKE: % stands for any text, also none, and _ for one character.
    /// The whole text must fit, and upper and lower case differ.
    /// </summary>
    private static bool Like(string text, string pattern)
    {
        int at = 0, p = 0;
        int after = -1, tried = 0;                            // past the last %, and where the text was last tried
        while (true)
        {
            if (p == pattern.Length)
            {
                if (at == text.Length) return true;
            }
            else if (pattern[p] == '%')
            {
                if (++p == pattern.Length) return true;
                after = p;
                tried = at;
                continue;
            }
            else if (at < text.Length && pattern[p] == '_')
            {
                at = NextCharacter(text, at);
                p++;
                continue;
            }
            else if (at < text.Length && pattern[p] == text[at])
            {
                at++;
                p++;
                continue;
            }
            // It does not fit here: let the last % take one character more.
            if (after < 0 || tried >= text.Length) return false;
            at = tried = NextCharacter(text, tried);
            p = after;
        }
    }

    /// <summary>A character outside the basic plane, such as an emoji, is two chars long.</summary>
    private static int NextCharacter(string text, int at) => at + (char.IsSurrogatePair(text, at) ? 2 : 1);

    /// <summary>Text next to a number is read as a number when it is one.</summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    private static void Coerce(ref Val left, ref Val right)
    {
        if (left.Kind == Kind.Text && right.Kind == Kind.Number && AsNumber(left.Text!, out var a)) left = Val.Of(a);
        else if (left.Kind == Kind.Number && right.Kind == Kind.Text && AsNumber(right.Text!, out var b)) right = Val.Of(b);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    private static bool AsNumber(string text, out double number) =>
        double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out number);

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    private static bool Same(Val left, Val right) => (left.Kind, right.Kind) switch
    {
        (Kind.Null, Kind.Null) => true,
        (Kind.Text, Kind.Text) => string.Equals(left.Text, right.Text, StringComparison.Ordinal),
        (Kind.Number, Kind.Number) => left.Number == right.Number,
        (Kind.Flag, Kind.Flag) => left.Flag == right.Flag,
        _ => false,
    };

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    private static bool Order(Val left, Val right, out int order)
    {
        order = 0;
        if (left.Kind == Kind.Text && right.Kind == Kind.Text)
        {
            order = string.CompareOrdinal(left.Text, right.Text);
            return true;
        }
        if (left.Kind == Kind.Number && right.Kind == Kind.Number)
        {
            order = left.Number.CompareTo(right.Number);
            return true;
        }
        return false;
    }
}
