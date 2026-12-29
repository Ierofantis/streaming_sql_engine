using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;

namespace StreamingSql.Domain.Questions;

/// <summary>
/// A question put together from choices instead of typed: how the files belong
/// together, which file's rows to show, which of them, under what conditions and
/// with which columns. It always knows the query that says the same thing.
/// </summary>
public sealed class Comparison
{
    private readonly List<TableShape> _tables;
    private readonly List<Link> _links;
    private readonly List<LookAlike> _lookAlikes;
    private readonly List<Condition> _conditions = [];
    private readonly List<TableName> _missingFrom = [];
    private List<ColumnRef> _columns = [];

    private Comparison(List<TableShape> tables, List<Link> links, List<LookAlike> lookAlikes)
    {
        _tables = tables;
        _links = links;
        _lookAlikes = lookAlikes;
        Main = tables[0].Name;
        _missingFrom.AddRange(Others());
        _columns = DefaultColumns();
    }

    public IReadOnlyList<TableShape> Tables => _tables;
    /// <summary>One per file after the first: the columns that tie it to a file before it.</summary>
    public IReadOnlyList<Link> Links => _links;
    public IReadOnlyList<LookAlike> LookAlikes => _lookAlikes;
    public IReadOnlyList<Condition> Conditions => _conditions;
    public IReadOnlyList<ColumnRef> Columns => _columns;
    public IReadOnlyList<TableName> MissingFrom => _missingFrom;
    public TableName Main { get; private set; }
    public RowChoice Show { get; private set; } = RowChoice.InEveryFile;
    public bool MissingFromAny { get; private set; }
    public bool KeepWhenAny { get; private set; }
    public bool ColumnsChosenByHand { get; private set; }

    /// <summary>
    /// Begins a comparison of the given files. A proposed link is used when it
    /// holds; otherwise the files are tied on their first columns until the person says better.
    /// </summary>
    public static Comparison Start(
        IReadOnlyList<TableShape> tables,
        IReadOnlyList<Link?>? proposedLinks = null,
        IReadOnlyList<LookAlike>? lookAlikes = null)
    {
        if (tables.Count == 0) throw new DomainException("Add a file first.");
        var list = tables.ToList();
        var links = new List<Link>();
        for (var index = 1; index < list.Count; index++)
        {
            var proposed = proposedLinks is not null && index - 1 < proposedLinks.Count ? proposedLinks[index - 1] : null;
            links.Add(proposed is not null && Holds(list, index, proposed)
                ? proposed
                : new Link(new ColumnRef(list[0].Name, list[0].Columns[0]), new ColumnRef(list[index].Name, list[index].Columns[0])));
        }
        var alike = (lookAlikes ?? []).Where(pair => Exists(list, pair.A) && Exists(list, pair.B) && !pair.A.Table.Equals(pair.B.Table)).ToList();
        return new Comparison(list, links, alike);
    }

    // ------------------------------------------------------------- choices

    /// <summary>Ties a file to one before it on a pair of columns.</summary>
    public void LinkOn(Link link)
    {
        var index = _tables.FindIndex(table => table.Name.Equals(link.Right.Table));
        if (index < 1 || !Holds(_tables, index, link))
            throw new DomainException("A file is matched on one of its own columns and a column of a file above it.");
        _links[index - 1] = link;
        RefreshColumns();
    }

    public void ChooseMain(TableName table)
    {
        Shape(table);
        Main = table;
        _missingFrom.Clear();
        _missingFrom.AddRange(Others());
        RefreshColumns();
    }

    public void ShowRows(RowChoice choice)
    {
        Show = choice;
        if (_missingFrom.Count == 0) _missingFrom.AddRange(Others());
        RefreshColumns();
    }

    /// <summary>Adds or removes a file from the ones a row must be missing from. One always stays.</summary>
    public void ToggleMissingFrom(TableName table)
    {
        if (table.Equals(Main)) throw new DomainException("A file cannot be missing from itself.");
        Shape(table);
        if (!_missingFrom.Remove(table)) _missingFrom.Add(table);
        else if (_missingFrom.Count == 0) _missingFrom.Add(table);
    }

    /// <summary>Missing from at least one of the chosen files (true) or from all of them (false).</summary>
    public void MissingFromAnyOf(bool any) => MissingFromAny = any;

    public void KeepRowWhenAny(bool any) => KeepWhenAny = any;

    public Condition AddCondition()
    {
        var condition = new Condition(new ColumnRef(Main, Shape(Main).Columns[0]), Test.Same);
        _conditions.Add(condition);
        return condition;
    }

    public void ChangeCondition(int index, Condition condition)
    {
        if (!Exists(_tables, condition.Subject)) throw new DomainException("That column is not in the files.");
        _conditions[index] = condition;
    }

    public void RemoveCondition(int index) => _conditions.RemoveAt(index);

    /// <summary>Takes up a suggestion: show the rows where two look-alike columns differ, with both columns.</summary>
    public void CompareColumns(LookAlike pair)
    {
        if (!IsCompared(pair)) _conditions.Add(new Condition(pair.A, Test.Differs, WithColumn: true, Other: pair.B));
        if (Show == RowChoice.MissingFromOthers)
        {
            Show = RowChoice.InEveryFile;
            if (!ColumnsChosenByHand) _columns = DefaultColumns();
        }
        foreach (var column in new[] { pair.A, pair.B })
            if (!_columns.Contains(column)) _columns.Add(column);
    }

    public bool IsCompared(LookAlike pair) =>
        _conditions.Any(condition => condition.WithColumn && condition.Subject.Equals(pair.A) && pair.B.Equals(condition.Other));

    public void ToggleColumn(ColumnRef column)
    {
        if (!Exists(_tables, column)) throw new DomainException("That column is not in the files.");
        if (!_columns.Remove(column)) _columns.Add(column);
        ColumnsChosenByHand = true;
    }

    // ----------------------------------------------------------- the query

    /// <summary>
    /// The joins in the order a query needs them: starting from the main file,
    /// each file is joined to one that is already there.
    /// </summary>
    public IReadOnlyList<Link> JoinPlan()
    {
        var joined = new List<TableName> { Main };
        var steps = new List<Link>();
        for (var moved = true; moved;)
        {
            moved = false;
            foreach (var link in _links)
            {
                var hasLeft = joined.Contains(link.Left.Table);
                var hasRight = joined.Contains(link.Right.Table);
                if (hasLeft == hasRight) continue;
                steps.Add(hasLeft ? link : new Link(link.Right, link.Left));
                joined.Add(hasLeft ? link.Right.Table : link.Left.Table);
                moved = true;
            }
        }
        return steps;
    }

    public string ToSql()
    {
        var chosen = _columns.Where(column => Exists(_tables, column)).ToList();
        if (chosen.Count == 0) chosen = DefaultColumns();
        var select = chosen.Select(column =>
            chosen.Count(other => other.Column == column.Column) > 1
                ? $"{column} AS {SqlNames.Word($"{column.Table}_{column.Column}")}"
                : column.ToString());

        var lines = new List<string> { $"SELECT {string.Join(", ", select)}", $"FROM {Main}" };
        var where = new List<string>();
        var word = Show == RowChoice.InEveryFile ? "JOIN" : "LEFT JOIN";
        var absent = new List<string>();
        foreach (var step in JoinPlan())
        {
            lines.Add($"{word} {step.Right.Table} ON {step.Left} = {step.Right}");
            if (Show == RowChoice.MissingFromOthers && (_tables.Count == 2 || _missingFrom.Contains(step.Right.Table)))
                absent.Add($"{step.Right} IS NULL");
        }
        if (absent.Count > 0)
            where.Add(MissingFromAny && absent.Count > 1 ? $"({string.Join(" OR ", absent)})" : string.Join(" AND ", absent));

        var tests = _conditions.Select(Written).OfType<string>().ToList();
        if (tests.Count > 0)
        {
            var joined = string.Join(KeepWhenAny ? " OR " : " AND ", tests);
            where.Add(KeepWhenAny && tests.Count > 1 && where.Count > 0 ? $"({joined})" : joined);
        }
        if (where.Count > 0) lines.Add($"WHERE {string.Join(" AND ", where)}");
        return string.Join("\n", lines);
    }

    /// <summary>A condition as query text, or null while it is unfinished.</summary>
    private string? Written(Condition condition)
    {
        if (!Exists(_tables, condition.Subject)) return null;
        var op = condition.Test switch
        {
            Test.Same => "=", Test.Differs => "!=", Test.Greater => ">", Test.Less => "<",
            Test.AtLeast => ">=", Test.AtMost => "<=", _ => "",
        };
        if (condition.Test == Test.Empty) return $"{condition.Subject} IS NULL";
        if (condition.Test == Test.Filled) return $"{condition.Subject} IS NOT NULL";
        if (condition.SearchesText)
        {
            if (string.IsNullOrWhiteSpace(condition.Value)) return null;
            var text = condition.Value.Replace("'", "''");
            return condition.Test switch
            {
                Test.Contains => $"{condition.Subject} LIKE '%{text}%'",
                Test.Lacks => $"{condition.Subject} NOT LIKE '%{text}%'",
                Test.StartsWith => $"{condition.Subject} LIKE '{text}%'",
                _ => $"{condition.Subject} LIKE '%{text}'",
            };
        }
        if (condition.WithColumn)
            return condition.Other is not null && Exists(_tables, condition.Other) ? $"{condition.Subject} {op} {condition.Other}" : null;
        var value = condition.Value.Trim();
        return value.Length == 0 ? null : $"{condition.Subject} {op} {SqlNames.Literal(value)}";
    }

    // ------------------------------------------------------------- helpers

    private void RefreshColumns()
    {
        if (!ColumnsChosenByHand) _columns = DefaultColumns();
    }

    private List<ColumnRef> DefaultColumns()
    {
        var picked = new List<ColumnRef>();
        void Add(ColumnRef column)
        {
            if (!picked.Contains(column)) picked.Add(column);
        }

        var joins = JoinPlan();
        if (joins.FirstOrDefault(join => join.Left.Table.Equals(Main)) is { } first) Add(first.Left);
        foreach (var column in Shape(Main).Columns.Take(4)) Add(new ColumnRef(Main, column));
        if (Show == RowChoice.MissingFromOthers) return picked;

        foreach (var join in joins)
        {
            var table = join.Right.Table;
            var liked = _lookAlikes.Where(pair => pair.B.Table.Equals(table)).Select(pair => pair.B.Column)
                .Concat(_lookAlikes.Where(pair => pair.A.Table.Equals(table)).Select(pair => pair.A.Column))
                .Distinct().ToList();
            var rest = Shape(table).Columns.Where(column => column != join.Right.Column && !liked.Contains(column));
            foreach (var column in liked.Concat(rest).Take(2)) Add(new ColumnRef(table, column));
        }
        return picked;
    }

    private IEnumerable<TableName> Others() => _tables.Select(table => table.Name).Where(name => !name.Equals(Main));

    private TableShape Shape(TableName name) =>
        _tables.FirstOrDefault(table => table.Name.Equals(name)) ?? throw new DomainException($"There is no file named {name}.");

    private static bool Exists(List<TableShape> tables, ColumnRef column) =>
        tables.Any(table => table.Name.Equals(column.Table) && table.Has(column.Column));

    private static bool Holds(List<TableShape> tables, int index, Link link)
    {
        var left = tables.FindIndex(table => table.Name.Equals(link.Left.Table));
        return left >= 0 && left < index && link.Right.Table.Equals(tables[index].Name)
            && Exists(tables, link.Left) && Exists(tables, link.Right);
    }
}
