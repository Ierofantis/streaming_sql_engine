using System.Text.RegularExpressions;
using StreamingSql.Domain.Files;

namespace StreamingSql.Domain.Questions;

/// <summary>What two files seem to have in common.</summary>
public sealed record Suggestion(Link? Key, double Confidence, IReadOnlyList<LookAlike> Pairs);

/// <summary>
/// Guesses which columns of two files hold the same thing, from their names and
/// from the values in their first rows: the column to match the files on, and the
/// columns worth comparing.
/// </summary>
public static partial class ColumnMatcher
{
    /// <summary>Beyond this many files only the first is compared with each of the others.</summary>
    public const int EveryPairUpTo = 6;

    private static readonly string[][] Synonyms =
    [
        ["ean", "ean13", "barcode", "gtin", "upc"],
        ["sku", "code", "mpn", "partnumber", "productcode", "itemcode", "ref", "reference"],
        ["id", "productid", "itemid", "pid"],
        ["price", "cost", "amount", "retailprice", "supplierprice", "unitprice", "wholesaleprice"],
        ["qty", "quantity", "stock", "availability", "inventory", "onhand"],
        ["name", "title", "productname", "description", "label"],
        ["brand", "manufacturer", "vendor", "maker"],
        ["category", "group", "family", "department"],
    ];

    private static readonly HashSet<string> KeyHints = ["ean", "ean13", "barcode", "gtin", "upc", "sku", "id", "code", "mpn"];

    /// <summary>A comparison of the files, begun with the best guesses.</summary>
    public static Comparison Begin(IReadOnlyList<DataFile> files)
    {
        var links = new List<Link?>();
        var alike = new List<LookAlike>();
        foreach (var file in files.Skip(1))
        {
            var guess = Suggest(files[0], file);
            links.Add(guess.Key);
            alike.AddRange(guess.Pairs);
        }
        if (files.Count <= EveryPairUpTo)
        {
            for (var left = 1; left < files.Count; left++)
                for (var right = left + 1; right < files.Count; right++)
                    alike.AddRange(Suggest(files[left], files[right]).Pairs);
        }
        return Comparison.Start(files.Select(file => file.Shape).ToList(), links, alike);
    }

    public static Suggestion Suggest(DataFile a, DataFile b)
    {
        var columnsA = a.Columns.Select((name, index) => new Profile(name, a, index)).ToList();
        var columnsB = b.Columns.Select((name, index) => new Profile(name, b, index)).ToList();

        var scored = new List<Score>();
        foreach (var ca in columnsA)
        {
            foreach (var cb in columnsB)
            {
                var overlap = ca.Distinct.Count > 0 && cb.Distinct.Count > 0
                    ? (double)ca.Distinct.Count(cb.Distinct.Contains) / Math.Min(ca.Distinct.Count, cb.Distinct.Count)
                    : 0.0;
                var shape = 0.0;
                if (ca.Values.Count > 0 && cb.Values.Count > 0)
                {
                    var digitGap = Math.Abs(ca.Digits - cb.Digits);
                    var lengthGap = Math.Abs(ca.Length - cb.Length) / Math.Max(Math.Max(ca.Length, cb.Length), 1);
                    shape = Math.Max(0.0, 1 - digitGap - lengthGap);
                }
                scored.Add(new Score(ca, cb, NameScore(ca.Tokens, cb.Tokens), overlap, shape, Math.Min(ca.Unique, cb.Unique)));
            }
        }

        Link? key = null;
        var confidence = 0.0;
        var best = scored.MaxBy(KeyScore);
        if (best is not null && KeyScore(best) > 0.15)
        {
            key = new Link(new ColumnRef(a.Name, best.A.Name), new ColumnRef(b.Name, best.B.Name));
            confidence = Math.Round(Math.Min(KeyScore(best), 1.0), 2);
        }

        var pairs = new List<LookAlike>();
        var usedB = new HashSet<string>();
        if (key is not null) usedB.Add(key.Right.Column);
        foreach (var score in scored.OrderByDescending(score => score.Name))
        {
            if (score.Name < 0.6) break;
            if (key is not null && score.A.Name == key.Left.Column) continue;
            if (usedB.Contains(score.B.Name) || pairs.Any(pair => pair.A.Column == score.A.Name)) continue;
            usedB.Add(score.B.Name);
            pairs.Add(new LookAlike(new ColumnRef(a.Name, score.A.Name), new ColumnRef(b.Name, score.B.Name)));
        }
        return new Suggestion(key, confidence, pairs);
    }

    private static double KeyScore(Score score)
    {
        var hint = score.A.Tokens.Any(KeyHints.Contains) || score.B.Tokens.Any(KeyHints.Contains) ? 0.15 : 0.0;
        return (0.4 * score.Name + 0.3 * score.Overlap + 0.1 * score.Shape + hint) * (0.4 + 0.6 * score.Unique);
    }

    private static double NameScore(List<string> a, List<string> b)
    {
        if (a.Count == 0 || b.Count == 0) return 0.0;
        var joinedA = string.Concat(a);
        var joinedB = string.Concat(b);
        if (joinedA == joinedB) return 1.0;
        foreach (var group in Synonyms)
        {
            var hitA = group.Contains(joinedA) || a.Any(group.Contains);
            var hitB = group.Contains(joinedB) || b.Any(group.Contains);
            if (hitA && hitB) return 0.85;
        }
        var shared = a.Intersect(b).Count();
        return shared > 0 ? 0.6 * shared / Math.Max(a.Distinct().Count(), b.Distinct().Count()) : 0.0;
    }

    private static List<string> Tokenize(string name)
    {
        var spaced = CamelBreak().Replace(name, "$1 $2");
        return NotWord().Split(spaced.ToLowerInvariant()).Where(token => token.Length > 0).ToList();
    }

    private sealed record Score(Profile A, Profile B, double Name, double Overlap, double Shape, double Unique);

    private sealed class Profile
    {
        public string Name { get; }
        public List<string> Tokens { get; }
        public List<string> Values { get; } = [];
        public HashSet<string> Distinct { get; }
        public double Digits { get; }
        public double Length { get; }
        public double Unique { get; }

        public Profile(string name, DataFile file, int index)
        {
            Name = name;
            Tokens = Tokenize(name);
            foreach (var row in file.Sample)
            {
                var text = index < row.Count ? row[index]?.Trim().ToLowerInvariant() : null;
                if (!string.IsNullOrEmpty(text)) Values.Add(text);
            }
            Distinct = Values.ToHashSet();
            if (Values.Count == 0) return;
            Digits = (double)Values.Count(LooksNumeric) / Values.Count;
            Length = Values.Average(value => (double)value.Length);
            Unique = (double)Distinct.Count / Values.Count;
        }

        private static bool LooksNumeric(string value)
        {
            var dots = 0;
            var digits = 0;
            for (var at = 0; at < value.Length; at++)
            {
                var c = value[at];
                if (char.IsDigit(c)) digits++;
                else if (c == '.' && dots++ == 0) continue;
                else if (c == '-' && at == 0) continue;
                else return false;
            }
            return digits > 0;
        }
    }

    [GeneratedRegex("([a-z0-9])([A-Z])")]
    private static partial Regex CamelBreak();

    [GeneratedRegex("[^a-z0-9]+")]
    private static partial Regex NotWord();
}
