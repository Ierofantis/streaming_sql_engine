using System.Globalization;
using System.Text;

namespace StreamingSql.Domain.Querying;

/// <summary>
/// Reads the query language: SELECT columns FROM a table, JOIN or LEFT JOIN more
/// tables on one equality each, and an optional WHERE. Anything else is refused
/// with a sentence that says what is not supported.
/// </summary>
public sealed class SqlParser
{
    private enum Kind { Word, Name, Text, Number, Symbol, End }

    private readonly record struct Token(Kind Kind, string Text, int At);

    private static readonly HashSet<string> Keywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "select", "from", "join", "left", "inner", "outer", "on", "where", "and", "or", "not", "in", "is", "null", "as", "like",
    };

    private static readonly Dictionary<string, string> Unsupported = new(StringComparer.OrdinalIgnoreCase)
    {
        ["group"] = "GROUP BY", ["order"] = "ORDER BY", ["limit"] = "LIMIT", ["having"] = "HAVING",
        ["distinct"] = "DISTINCT", ["union"] = "UNION", ["between"] = "BETWEEN",
        ["case"] = "CASE", ["right"] = "RIGHT JOIN", ["full"] = "FULL JOIN", ["cross"] = "CROSS JOIN",
        ["insert"] = "INSERT", ["update"] = "UPDATE", ["delete"] = "DELETE", ["with"] = "WITH",
    };

    private readonly List<Token> _tokens;
    private int _at;

    private SqlParser(List<Token> tokens) => _tokens = tokens;

    public static SelectQuery Parse(string sql)
    {
        if (string.IsNullOrWhiteSpace(sql)) throw new QueryException("Write a query first.");
        var parser = new SqlParser(Tokens(sql));
        var query = parser.Query();
        return query;
    }

    // ---------------------------------------------------------------- tokens

    private static List<Token> Tokens(string sql)
    {
        var tokens = new List<Token>();
        var at = 0;
        while (at < sql.Length)
        {
            var c = sql[at];
            if (char.IsWhiteSpace(c)) { at++; continue; }
            if (c == '-' && at + 1 < sql.Length && sql[at + 1] == '-')
            {
                while (at < sql.Length && sql[at] != '\n') at++;
                continue;
            }
            var start = at;
            if (char.IsLetter(c) || c == '_')
            {
                while (at < sql.Length && (char.IsLetterOrDigit(sql[at]) || sql[at] == '_')) at++;
                tokens.Add(new Token(Kind.Word, sql[start..at], start));
            }
            else if (char.IsDigit(c) || (c == '.' && at + 1 < sql.Length && char.IsDigit(sql[at + 1])))
            {
                while (at < sql.Length && (char.IsDigit(sql[at]) || sql[at] == '.')) at++;
                if (at < sql.Length && sql[at] is 'e' or 'E')
                {
                    at++;
                    if (at < sql.Length && sql[at] is '+' or '-') at++;
                    while (at < sql.Length && char.IsDigit(sql[at])) at++;
                }
                tokens.Add(new Token(Kind.Number, sql[start..at], start));
            }
            else if (c is '\'' or '`' or '"' or '[')
            {
                var close = c == '[' ? ']' : c;
                var text = new StringBuilder();
                at++;
                while (true)
                {
                    if (at >= sql.Length) throw new QueryException($"The {(c == '\'' ? "text" : "name")} that starts with {c} is never closed.");
                    if (sql[at] == close)
                    {
                        if (at + 1 < sql.Length && sql[at + 1] == close && c != '[') { text.Append(close); at += 2; continue; }
                        at++;
                        break;
                    }
                    text.Append(sql[at++]);
                }
                tokens.Add(new Token(c == '\'' ? Kind.Text : Kind.Name, text.ToString(), start));
            }
            else
            {
                var two = at + 1 < sql.Length ? sql.Substring(at, 2) : "";
                if (two is "!=" or "<>" or "<=" or ">=") { tokens.Add(new Token(Kind.Symbol, two, start)); at += 2; }
                else if ("=<>(),.*;-+/".Contains(c)) { tokens.Add(new Token(Kind.Symbol, c.ToString(), start)); at++; }
                else throw new QueryException($"The character {c} has no meaning in a query.");
            }
        }
        tokens.Add(new Token(Kind.End, "", sql.Length));
        return tokens;
    }

    private Token Peek => _tokens[_at];

    private Token Next() => _tokens[_at++];

    private bool IsWord(string word) => Peek.Kind == Kind.Word && Peek.Text.Equals(word, StringComparison.OrdinalIgnoreCase);

    private bool IsSymbol(string symbol) => Peek.Kind == Kind.Symbol && Peek.Text == symbol;

    private bool TakeWord(string word)
    {
        if (!IsWord(word)) return false;
        _at++;
        return true;
    }

    private bool TakeSymbol(string symbol)
    {
        if (!IsSymbol(symbol)) return false;
        _at++;
        return true;
    }

    private void ExpectWord(string word)
    {
        if (!TakeWord(word)) throw Unexpected($"{word.ToUpperInvariant()} was expected");
    }

    private void ExpectSymbol(string symbol)
    {
        if (!TakeSymbol(symbol)) throw Unexpected($"\"{symbol}\" was expected");
    }

    private QueryException Unexpected(string expected)
    {
        var token = Peek;
        if (token.Kind == Kind.Word && Unsupported.TryGetValue(token.Text, out var feature))
            return new QueryException($"{feature} is not supported. A query here selects columns, joins files and filters rows with WHERE.");
        var found = token.Kind == Kind.End ? "the query ends" : $"\"{token.Text}\" was found";
        return new QueryException($"{expected}, but {found}.");
    }

    // ---------------------------------------------------------------- grammar

    private SelectQuery Query()
    {
        if (!IsWord("select")) throw Peek.Kind == Kind.Word && Unsupported.ContainsKey(Peek.Text)
            ? Unexpected("SELECT was expected")
            : new QueryException("A query starts with SELECT.");
        _at++;
        if (Peek.Kind == Kind.Word && Unsupported.ContainsKey(Peek.Text)) throw Unexpected("a column was expected");

        var items = new List<SelectItem> { Item() };
        while (TakeSymbol(",")) items.Add(Item());

        ExpectWord("from");
        var from = Table();
        var joins = new List<JoinClause>();
        while (true)
        {
            var keep = false;
            if (TakeWord("left")) { TakeWord("outer"); keep = true; ExpectWord("join"); }
            else if (TakeWord("inner")) ExpectWord("join");
            else if (!TakeWord("join")) break;
            var table = Table();
            ExpectWord("on");
            var a = Column("a column");
            if (!TakeSymbol("=")) throw new QueryException($"A join is made on one equality, like ON {a.Table ?? "a"}.{a.Column} = {table.Label}.column.");
            var b = Column("a column");
            if (IsWord("and") || IsWord("or")) throw new QueryException("A join is made on one equality only. Put further conditions in WHERE.");
            joins.Add(new JoinClause(keep, table, a, b));
        }

        Expr? where = null;
        if (TakeWord("where")) where = Or();
        TakeSymbol(";");
        if (Peek.Kind != Kind.End) throw Unexpected("the end of the query was expected");
        return new SelectQuery(items, from, joins, where);
    }

    private SelectItem Item()
    {
        if (TakeSymbol("*")) return new SelectItem(null, null, null);
        if (Peek.Kind is Kind.Word or Kind.Name && _tokens[_at + 1] is { Kind: Kind.Symbol, Text: "(" })
            throw new QueryException($"Functions such as {Peek.Text.ToUpperInvariant()}() are not supported. List the columns you want.");
        var first = Name("a column");
        string? table = null;
        string? column = first;
        if (TakeSymbol("."))
        {
            table = first;
            column = TakeSymbol("*") ? null : Name("a column");
        }
        string? alias = null;
        if (TakeWord("as")) alias = Name("a name for the column");
        else if (Peek.Kind == Kind.Name || (Peek.Kind == Kind.Word && !Keywords.Contains(Peek.Text) && !Unsupported.ContainsKey(Peek.Text)))
            alias = Next().Text;
        if (column is null && alias is not null) throw new QueryException("A * cannot be renamed with AS.");
        return new SelectItem(table, column, alias);
    }

    private TableRef Table()
    {
        if (IsSymbol("(")) throw new QueryException("Subqueries are not supported. Name a file after FROM or JOIN.");
        var name = Name("a file's name");
        string? alias = null;
        if (TakeWord("as")) alias = Name("a short name for the file");
        else if (Peek.Kind == Kind.Name || (Peek.Kind == Kind.Word && !Keywords.Contains(Peek.Text) && !Unsupported.ContainsKey(Peek.Text)))
            alias = Next().Text;
        return new TableRef(name, alias);
    }

    private string Name(string what)
    {
        var token = Peek;
        if (token.Kind == Kind.Name || (token.Kind == Kind.Word && !Keywords.Contains(token.Text)))
        {
            if (token.Kind == Kind.Word && Unsupported.ContainsKey(token.Text)) throw Unexpected($"{what} was expected");
            _at++;
            return token.Text;
        }
        throw Unexpected($"{what} was expected");
    }

    private ColumnExpr Column(string what)
    {
        var first = Name(what);
        return TakeSymbol(".") ? new ColumnExpr(first, Name("a column")) : new ColumnExpr(null, first);
    }

    private Expr Or()
    {
        var left = And();
        while (TakeWord("or")) left = new OrExpr(left, And());
        return left;
    }

    private Expr And()
    {
        var left = Not();
        while (TakeWord("and")) left = new AndExpr(left, Not());
        return left;
    }

    private Expr Not() => TakeWord("not") ? new NotExpr(Not()) : Test();

    private Expr Test()
    {
        if (TakeSymbol("("))
        {
            var inner = Or();
            ExpectSymbol(")");
            return inner;
        }
        var left = Operand();
        if (TakeWord("is"))
        {
            var negated = TakeWord("not");
            ExpectWord("null");
            if (left is not ColumnExpr) throw new QueryException("IS NULL tests a column.");
            Expr test = new IsNullExpr(left);
            return negated ? new NotExpr(test) : test;
        }
        var negate = false;
        if (IsWord("not") && _tokens[_at + 1] is { Kind: Kind.Word } after && after.Text.ToLowerInvariant() is "in" or "like")
        {
            _at++;
            negate = true;
        }
        if (TakeWord("like"))
        {
            if (left is not ColumnExpr) throw new QueryException("LIKE tests a column.");
            if (Peek.Kind != Kind.Text) throw new QueryException("LIKE needs a pattern in single quotes, like '%lamp%'. % stands for any text and _ for one character.");
            Expr test = new LikeExpr(left, Next().Text);
            if (IsWord("escape")) throw new QueryException("ESCAPE is not supported: in a LIKE pattern % and _ always stand for other text.");
            return negate ? new NotExpr(test) : test;
        }
        if (TakeWord("in"))
        {
            ExpectSymbol("(");
            if (IsWord("select")) throw new QueryException("Subqueries are not supported. List the values inside IN (...).");
            var options = new List<Expr> { Operand() };
            while (TakeSymbol(",")) options.Add(Operand());
            ExpectSymbol(")");
            Expr test = new InExpr(left, options);
            return negate ? new NotExpr(test) : test;
        }
        if (Peek.Kind == Kind.Symbol && Peek.Text is "=" or "!=" or "<>" or "<" or ">" or "<=" or ">=")
        {
            var op = Next().Text switch
            {
                "=" => CompareOp.Eq, "!=" or "<>" => CompareOp.Ne, "<" => CompareOp.Lt,
                ">" => CompareOp.Gt, "<=" => CompareOp.Le, _ => CompareOp.Ge,
            };
            return new CompareExpr(op, left, Operand());
        }
        if (Peek.Kind == Kind.Symbol && Peek.Text is "+" or "-" or "*" or "/")
            throw new QueryException("Arithmetic (+ - * /) is not supported: the values in the files are text.");
        throw Unexpected("a comparison such as =, !=, <, > or IS NULL was expected");
    }

    private Expr Operand()
    {
        var token = Peek;
        switch (token.Kind)
        {
            case Kind.Text:
                _at++;
                return new TextExpr(token.Text);
            case Kind.Number:
                _at++;
                return new NumberExpr(Number(token.Text));
            case Kind.Symbol when token.Text is "-" or "+":
                _at++;
                if (Peek.Kind != Kind.Number) throw Unexpected("a number was expected");
                var number = Number(Next().Text);
                return new NumberExpr(token.Text == "-" ? -number : number);
            case Kind.Word when token.Text.Equals("null", StringComparison.OrdinalIgnoreCase):
                throw new QueryException("Compare with NULL using IS NULL or IS NOT NULL.");
            case Kind.Word or Kind.Name:
                if (_tokens[_at + 1] is { Kind: Kind.Symbol, Text: "(" } && token.Kind == Kind.Word && !Keywords.Contains(token.Text))
                    throw new QueryException($"Functions such as {token.Text.ToUpperInvariant()}() are not supported.");
                return Column("a column or a value");
            default:
                throw Unexpected("a column or a value was expected");
        }
    }

    private static double Number(string text) =>
        double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
            ? number
            : throw new QueryException($"{text} is not a number.");
}
