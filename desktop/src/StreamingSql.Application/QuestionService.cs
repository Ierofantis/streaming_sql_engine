using System.Text.RegularExpressions;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Domain.Licensing;
using StreamingSql.Domain.Querying;
using StreamingSql.Domain.Questions;

namespace StreamingSql.Application;

/// <summary>Whether a query can run on the files, and what it would return.</summary>
public sealed record QueryCheck(bool Ok, string Message, IReadOnlyList<string> Columns);

/// <summary>The query written for a question in plain language, or why none could be written.</summary>
public sealed record Answer(string Sql, string? Problem, int Attempts);

/// <summary>The language model could not be reached or refused. The message is for the person.</summary>
public sealed class AskException(string message) : DomainException(message);

/// <summary>Step two: the question, picked with buttons or described in words.</summary>
public sealed partial class QuestionService(ILanguageModel model, LicenseService licenses)
{
    public const int Attempts = 3;

    internal const string Rules = """
        You write SQL for a small streaming SQL engine. It supports much less than a database, so follow these rules exactly.

        Allowed shape:
        SELECT <columns> FROM <table> [<alias>] [JOIN | LEFT JOIN <table> [<alias>] ON <earlier>.<col> = <new>.<col>] ... [WHERE <condition>]

        Rules:
        - Only SELECT. No GROUP BY, ORDER BY, LIMIT, DISTINCT, HAVING, UNION, subqueries, aggregates (COUNT, SUM, AVG, MIN, MAX), window functions.
        - No SELECT *. List columns. Every column, everywhere, is written with its table or alias in front: o.price, never price.
        - A column may be renamed with AS. Give two output columns with the same name different names with AS.
        - Only JOIN (inner) and LEFT JOIN. The ON condition is exactly one equality between two columns: the column of a table that already appears earlier in the query on the LEFT of '=', the column of the table being joined on the RIGHT.
        - WHERE may use =, !=, <, >, <=, >=, AND, OR, NOT, IN (...), LIKE, NOT LIKE, IS NULL, IS NOT NULL and parentheses. Nothing else: no ILIKE, BETWEEN, CASE, functions, casts or string concatenation.
        - All values in the files are text. To compare a column as a number, compare it with a number literal without quotes: o.price > 100. To compare as text, use single quotes: o.status = 'active'. Comparing two columns compares them as text.
        - LIKE takes a pattern in single quotes: % is any text, _ is one character, and upper and lower case differ. NOT LIKE also keeps empty cells.
        - Do not use arithmetic (+ - * /): the values are text.
        - An empty cell is NULL. To find rows of one table with no match in another, use LEFT JOIN and WHERE <joined table>.<its join column> IS NULL.
        - When a condition could meet a NULL, test IS NULL first: (o.qty IS NULL OR o.qty < 5).
        - Column names with spaces or punctuation are written in backticks: o.`unit price`.
        - Use only the tables and columns listed below, spelled exactly as given.

        Answer with the SQL only: no explanation, no code fence. If the request cannot be expressed under these rules, answer with one line starting with CANNOT: followed by a short reason and what would work instead.
        """;

    /// <summary>Asking in words is the licensed part of the app, and it needs a key for the model.</summary>
    public bool CanAsk => License is not null && model.Ready;

    public License? License => licenses.Current;

    /// <summary>Why there is no license in force; null when there is one.</summary>
    public string? LicenseProblem => licenses.Problem;

    public License Activate(string key) => licenses.Activate(key);

    public string Model => model.Model;

    public void UseKey(string key)
    {
        if (string.IsNullOrWhiteSpace(key)) throw new DomainException("Paste your OpenAI key first.");
        model.UseKey(key.Trim());
    }

    /// <summary>A comparison of the files, begun with the best guesses about how they belong together.</summary>
    public Comparison Begin(Workspace workspace) => ColumnMatcher.Begin(workspace.Files);

    public QueryCheck Check(Workspace workspace, string sql)
    {
        try
        {
            var plan = QueryPlanner.Plan(sql, workspace.Shapes);
            var count = plan.Output.Count;
            return new QueryCheck(true, $"Ready to run · {count} {(count == 1 ? "column" : "columns")} in the result",
                plan.Output.Select(column => column.Name).ToList());
        }
        catch (DomainException problem)
        {
            return new QueryCheck(false, problem.Message, []);
        }
    }

    /// <summary>
    /// Has the model write a query for the question. Only the question and the
    /// names of the files and their columns are sent; no row ever is. A query the
    /// engine refuses goes back to the model with the reason, for another try.
    /// </summary>
    public async Task<Answer> AskAsync(Workspace workspace, string question, CancellationToken cancel = default)
    {
        if (string.IsNullOrWhiteSpace(question)) throw new DomainException("Describe the rows you want first.");
        if (License is null) throw new AskException(licenses.Problem!);
        if (!model.Ready) throw new AskException("Asking in words needs an OpenAI key.");
        var schema = string.Join("\n", workspace.Files.Select(file => $"- {file.Name}: {string.Join(", ", file.Columns)}"));
        var messages = new List<ChatMessage>
        {
            new("system", Rules),
            new("user", $"Tables and their columns:\n{schema}\n\nRequest: {question.Trim()}"),
        };

        var sql = "";
        var problem = "";
        for (var attempt = 1; attempt <= Attempts; attempt++)
        {
            sql = Extract(await model.CompleteAsync(messages, cancel));
            var check = Check(workspace, sql);
            if (check.Ok) return new Answer(Layout(sql), null, attempt);
            problem = check.Message;
            messages.Add(new ChatMessage("assistant", sql));
            messages.Add(new ChatMessage("user",
                $"The engine rejected that query: {problem}\nWrite it again so that it follows the rules. SQL only."));
        }
        return new Answer(sql, problem, Attempts);
    }

    /// <summary>Questions worth trying, written with the names of the person's own files and columns.</summary>
    public IReadOnlyList<string> Examples(Comparison comparison)
    {
        var tables = comparison.Tables;
        var examples = new List<string>();
        if (tables.Count < 2)
        {
            examples.Add($"Rows of {tables[0].Name} where {tables[0].Columns[0]} is empty");
            return examples;
        }
        var a = tables[0].Name;
        var b = tables[1].Name;
        var idea = comparison.LookAlikes.FirstOrDefault(pair => Countable().IsMatch(pair.A.Column)) ?? comparison.LookAlikes.FirstOrDefault();
        if (idea is not null)
            examples.Add($"Rows where {idea.A.Table}'s {idea.A.Column} differs from {idea.B.Table}'s {idea.B.Column}");
        examples.Add($"Rows of {a} that are missing from {b}");
        examples.Add($"Rows of {b} that are missing from {a}");
        if (tables.Count > 2) examples.Add($"Rows of {a} that are in none of the other files");
        return examples;
    }

    private static string Extract(string answer)
    {
        var text = answer.Trim();
        var fenced = Fence().Match(text);
        if (fenced.Success) text = fenced.Groups[1].Value.Trim();
        var refusal = Cannot().Match(text);
        if (refusal.Success)
        {
            var reason = refusal.Groups[1].Value.Trim();
            throw new AskException(reason.Length > 0 ? reason : "This cannot be written in the query language.");
        }
        return text.TrimEnd(';', ' ', '\n', '\r');
    }

    /// <summary>The same query with each clause on its own line, for reading.</summary>
    internal static string Layout(string sql)
    {
        if (sql.Contains('\n')) return sql;
        return Clause().Replace(sql, match => "\n" + match.Value.TrimStart()).Trim();
    }

    [GeneratedRegex(@"```(?:sql)?\s*(.*?)```", RegexOptions.Singleline | RegexOptions.IgnoreCase)]
    private static partial Regex Fence();

    [GeneratedRegex(@"^(?:--\s*)?CANNOT:\s*(.*)", RegexOptions.Singleline | RegexOptions.IgnoreCase)]
    private static partial Regex Cannot();

    [GeneratedRegex(@"\s+(?:FROM|LEFT\s+(?:OUTER\s+)?JOIN|INNER\s+JOIN|JOIN|WHERE)\b(?=(?:[^']*'[^']*')*[^']*$)", RegexOptions.IgnoreCase)]
    private static partial Regex Clause();

    [GeneratedRegex("price|cost|amount|qty|quantity|stock", RegexOptions.IgnoreCase)]
    private static partial Regex Countable();
}
