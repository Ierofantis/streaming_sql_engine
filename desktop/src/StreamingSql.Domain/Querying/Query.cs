using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;

namespace StreamingSql.Domain.Querying;

/// <summary>The query cannot be read or cannot be run on these files. The message says why, for the person.</summary>
public sealed class QueryException(string message) : DomainException(message);

// ---------------------------------------------------------------- as written

/// <summary>A query as it was written, before it is checked against the files.</summary>
public sealed record SelectQuery(IReadOnlyList<SelectItem> Items, TableRef From, IReadOnlyList<JoinClause> Joins, Expr? Where);

/// <summary>One thing to show. A null column means every column (of one table, or of all).</summary>
public sealed record SelectItem(string? Table, string? Column, string? Alias);

public sealed record TableRef(string Name, string? Alias)
{
    public string Label => Alias ?? Name;
}

public sealed record JoinClause(bool KeepUnmatched, TableRef Table, ColumnExpr A, ColumnExpr B);

public enum CompareOp { Eq, Ne, Lt, Gt, Le, Ge }

public abstract record Expr;
public sealed record ColumnExpr(string? Table, string Column) : Expr;
public sealed record TextExpr(string Value) : Expr;
public sealed record NumberExpr(double Value) : Expr;
public sealed record CompareExpr(CompareOp Op, Expr Left, Expr Right) : Expr;
public sealed record AndExpr(Expr Left, Expr Right) : Expr;
public sealed record OrExpr(Expr Left, Expr Right) : Expr;
public sealed record NotExpr(Expr Inner) : Expr;
public sealed record IsNullExpr(Expr Column) : Expr;
public sealed record LikeExpr(Expr Column, string Pattern) : Expr;
public sealed record InExpr(Expr Needle, IReadOnlyList<Expr> Options) : Expr;

/// <summary>A column once the files are known: which table of the query, which column of its file.</summary>
public sealed record CellExpr(int Table, int Column) : Expr;

// ---------------------------------------------------------------- ready to run

/// <summary>
/// A query checked against the files and laid out for running: the first table is
/// read from start to end, and each join looks up the rows of one more table.
/// </summary>
public sealed record QueryPlan(
    IReadOnlyList<TableName> Tables,
    IReadOnlyList<JoinStep> Joins,
    IReadOnlyList<IReadOnlyList<Expr>> Filters,
    IReadOnlyList<OutputColumn> Output)
{
    /// <summary>The columns of each table that the query touches; the rest need not be read.</summary>
    public IReadOnlyList<IReadOnlySet<int>> ColumnsUsed()
    {
        var used = Tables.Select(_ => new HashSet<int>()).ToList();
        foreach (var column in Output) used[column.Table].Add(column.Column);
        for (var step = 0; step < Joins.Count; step++)
        {
            used[Joins[step].LeftTable].Add(Joins[step].LeftColumn);
            used[step + 1].Add(Joins[step].RightColumn);
        }
        foreach (var filter in Filters.SelectMany(filters => filters)) Collect(filter, used);
        return used;
    }

    private static void Collect(Expr expr, List<HashSet<int>> used)
    {
        switch (expr)
        {
            case CellExpr cell: used[cell.Table].Add(cell.Column); break;
            case CompareExpr compare: Collect(compare.Left, used); Collect(compare.Right, used); break;
            case AndExpr and: Collect(and.Left, used); Collect(and.Right, used); break;
            case OrExpr or: Collect(or.Left, used); Collect(or.Right, used); break;
            case NotExpr not: Collect(not.Inner, used); break;
            case IsNullExpr isNull: Collect(isNull.Column, used); break;
            case LikeExpr like: Collect(like.Column, used); break;
            case InExpr inside:
                Collect(inside.Needle, used);
                foreach (var option in inside.Options) Collect(option, used);
                break;
        }
    }
}

/// <summary>Join table n + 1 to the tables before it: a cell already in hand equals a column of the new table.</summary>
public sealed record JoinStep(int LeftTable, int LeftColumn, int RightColumn, bool KeepUnmatched);

public sealed record OutputColumn(string Name, int Table, int Column);
