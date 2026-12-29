using StreamingSql.Domain.Files;

namespace StreamingSql.Domain.Querying;

/// <summary>
/// Checks a query against the files it names and lays it out for running.
/// Every refusal says what is wrong in the words of the files: their names and columns.
/// </summary>
public static class QueryPlanner
{
    public static QueryPlan Plan(string sql, IReadOnlyList<TableShape> files) => Plan(SqlParser.Parse(sql), files);

    public static QueryPlan Plan(SelectQuery query, IReadOnlyList<TableShape> files)
    {
        var scope = new List<Scoped>();
        Enter(scope, query.From, files);

        var joins = new List<JoinStep>();
        foreach (var join in query.Joins)
        {
            var added = scope.Count;
            Enter(scope, join.Table, files);
            var a = Resolve(join.A, scope);
            var b = Resolve(join.B, scope);
            var (earlier, joined) = b.Table == added ? (a, b) : (b, a);
            if (joined.Table != added || earlier.Table == added)
                throw new QueryException(
                    $"The join of {join.Table.Label} must compare one of its own columns with a column of a file before it, " +
                    $"like ON {scope[0].Label}.column = {join.Table.Label}.column.");
            joins.Add(new JoinStep(earlier.Table, earlier.Column, joined.Column, join.KeepUnmatched));
        }

        var output = new List<OutputColumn>();
        foreach (var item in query.Items)
        {
            if (item.Column is not null)
            {
                var cell = Resolve(new ColumnExpr(item.Table, item.Column), scope);
                output.Add(new OutputColumn(item.Alias ?? scope[cell.Table].Shape.Columns[cell.Column], cell.Table, cell.Column));
                continue;
            }
            var from = item.Table is null ? Enumerable.Range(0, scope.Count) : [IndexOf(item.Table, scope)];
            foreach (var table in from)
                for (var column = 0; column < scope[table].Shape.Columns.Count; column++)
                    output.Add(new OutputColumn(scope[table].Shape.Columns[column], table, column));
        }
        // A * may bring the same column name from two files: say which file each comes from.
        var starred = query.Items.Any(item => item.Column is null);
        if (starred)
        {
            var seen = output.GroupBy(column => column.Name).Where(group => group.Count() > 1).Select(group => group.Key).ToHashSet();
            output = output.Select(column => seen.Contains(column.Name) ? column with { Name = $"{scope[column.Table].Label}_{column.Name}" } : column).ToList();
        }
        var twice = output.GroupBy(column => column.Name).FirstOrDefault(group => group.Count() > 1);
        if (twice is not null)
            throw new QueryException($"Two columns of the result are both named {twice.Key}. Rename one, like {twice.Key} AS other_{SafeWord(twice.Key)}.");

        var filters = scope.Select(_ => new List<Expr>()).ToList();
        foreach (var part in Conjuncts(query.Where))
        {
            var bound = Bind(part, scope);
            filters[LastTable(bound)].Add(bound);
        }

        return new QueryPlan(scope.Select(table => table.Shape.Name).ToList(), joins, filters, output);
    }

    private sealed record Scoped(string Label, TableShape Shape);

    private static void Enter(List<Scoped> scope, TableRef table, IReadOnlyList<TableShape> files)
    {
        var shape = files.FirstOrDefault(file => file.Name.Value.Equals(table.Name, StringComparison.OrdinalIgnoreCase))
            ?? throw new QueryException(files.Count == 0
                ? $"There is no file named {table.Name}."
                : $"There is no file named {table.Name}. Your files are: {string.Join(", ", files.Select(file => file.Name))}.");
        if (scope.Any(other => other.Label.Equals(table.Label, StringComparison.OrdinalIgnoreCase)))
            throw new QueryException($"{table.Label} appears twice. Give one of them a short name, like JOIN {table.Name} AS second.");
        scope.Add(new Scoped(table.Label, shape));
    }

    private static int IndexOf(string label, List<Scoped> scope)
    {
        var index = scope.FindIndex(table => table.Label.Equals(label, StringComparison.OrdinalIgnoreCase));
        if (index >= 0) return index;
        throw new QueryException($"{label} is not one of the files in this query ({string.Join(", ", scope.Select(table => table.Label))}).");
    }

    private static CellExpr Resolve(ColumnExpr column, List<Scoped> scope)
    {
        if (column.Table is not null)
        {
            var table = IndexOf(column.Table, scope);
            var at = Find(scope[table].Shape, column.Column);
            if (at >= 0) return new CellExpr(table, at);
            var columns = scope[table].Shape.Columns;
            var listed = string.Join(", ", columns.Take(12)) + (columns.Count > 12 ? ", …" : "");
            throw new QueryException($"{scope[table].Label} has no column named {column.Column}. Its columns are: {listed}.");
        }
        var owners = Enumerable.Range(0, scope.Count).Where(table => Find(scope[table].Shape, column.Column) >= 0).ToList();
        if (owners.Count == 1) return new CellExpr(owners[0], Find(scope[owners[0]].Shape, column.Column));
        if (owners.Count == 0) throw new QueryException($"No file in this query has a column named {column.Column}.");
        var names = owners.Select(table => $"{scope[table].Label}.{column.Column}");
        throw new QueryException($"{column.Column} is a column of more than one file. Write {string.Join(" or ", names)}.");
    }

    private static int Find(TableShape shape, string column)
    {
        for (var at = 0; at < shape.Columns.Count; at++)
            if (shape.Columns[at] == column) return at;
        for (var at = 0; at < shape.Columns.Count; at++)
            if (shape.Columns[at].Equals(column, StringComparison.OrdinalIgnoreCase)) return at;
        return -1;
    }

    private static IEnumerable<Expr> Conjuncts(Expr? expr) => expr switch
    {
        null => [],
        AndExpr and => Conjuncts(and.Left).Concat(Conjuncts(and.Right)),
        _ => [expr],
    };

    private static Expr Bind(Expr expr, List<Scoped> scope) => expr switch
    {
        ColumnExpr column => Resolve(column, scope),
        CompareExpr compare => compare with { Left = Bind(compare.Left, scope), Right = Bind(compare.Right, scope) },
        AndExpr and => new AndExpr(Bind(and.Left, scope), Bind(and.Right, scope)),
        OrExpr or => new OrExpr(Bind(or.Left, scope), Bind(or.Right, scope)),
        NotExpr not => new NotExpr(Bind(not.Inner, scope)),
        IsNullExpr isNull => new IsNullExpr(Bind(isNull.Column, scope)),
        LikeExpr like => like with { Column = Bind(like.Column, scope) },
        InExpr inside => new InExpr(Bind(inside.Needle, scope), inside.Options.Select(option => Bind(option, scope)).ToList()),
        _ => expr,
    };

    private static int LastTable(Expr expr) => expr switch
    {
        CellExpr cell => cell.Table,
        CompareExpr compare => Math.Max(LastTable(compare.Left), LastTable(compare.Right)),
        AndExpr and => Math.Max(LastTable(and.Left), LastTable(and.Right)),
        OrExpr or => Math.Max(LastTable(or.Left), LastTable(or.Right)),
        NotExpr not => LastTable(not.Inner),
        IsNullExpr isNull => LastTable(isNull.Column),
        LikeExpr like => LastTable(like.Column),
        InExpr inside => Math.Max(LastTable(inside.Needle), inside.Options.Select(LastTable).DefaultIfEmpty(0).Max()),
        _ => 0,
    };

    private static string SafeWord(string name) => new(name.Select(c => char.IsLetterOrDigit(c) ? c : '_').ToArray());
}
