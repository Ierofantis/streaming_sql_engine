using StreamingSql.Domain.Common;
using StreamingSql.Domain.Runs;
using StreamingSql.Infrastructure.Engine;

namespace StreamingSql.Tests;

/// <summary>The Rust engine of the library against the built-in one: the same rows, in the same order.</summary>
public class RustEngineTests
{
    private static readonly string[] Queries =
    [
        "SELECT c.ean, c.name, f.supplier_price FROM catalog c JOIN feed f ON c.ean = f.barcode WHERE c.price != f.supplier_price",
        "SELECT c.ean FROM catalog c LEFT JOIN feed f ON c.ean = f.barcode WHERE f.barcode IS NULL",
        "SELECT f.barcode, f.title FROM feed f LEFT JOIN catalog c ON f.barcode = c.ean LEFT JOIN warehouse w ON c.ean = w.ean WHERE c.ean IS NULL",
        "SELECT c.ean, w.on_hand, s.web_price FROM catalog c JOIN feed f ON c.ean = f.barcode JOIN warehouse w ON c.ean = w.ean JOIN webshop s ON c.ean = s.ean WHERE c.stock != w.on_hand",
        "SELECT c.ean, c.price FROM catalog c WHERE c.price > 150 AND (c.brand = 'Aldera' OR c.brand IN ('Calyx', 'Jurek')) AND NOT c.stock < 10",
        "SELECT c.ean, w.warehouse FROM catalog c LEFT JOIN warehouse w ON c.ean = w.ean WHERE w.on_hand IS NULL OR w.on_hand >= 240.5",
        "SELECT * FROM webshop s JOIN catalog c ON s.ean = c.ean WHERE s.visible = 'no' AND s.web_price <= c.price",
        "SELECT c.ean, c.name FROM catalog c WHERE c.name LIKE '%a%e%' AND c.brand NOT LIKE 'A%'",
        "SELECT c.ean, w.on_hand FROM catalog c LEFT JOIN warehouse w ON c.ean = w.ean WHERE w.on_hand LIKE '1_' OR c.price LIKE '%.5_'",
    ];

    [Fact]
    public async Task Both_engines_find_the_same_rows_in_the_same_order_on_any_number_of_cores()
    {
        if (!RustQueryEngine.IsAvailable) return;             // the library is not built here
        using var rust = new Bench();
        using var builtIn = new Bench(rust: false);
        await rust.Files.UseSamplesAsync(60_000, 4);
        await builtIn.Files.UseSamplesAsync(60_000, 4);

        foreach (var sql in Queries)
        {
            var expected = await builtIn.Rows(sql);
            Assert.Equal(StreamingQueryEngine.EngineName, builtIn.LastEngine);
            var count = await builtIn.Count(sql);
            Assert.NotEmpty(expected);
            foreach (var cores in new[] { 1, 2, 8 })
            {
                rust.Cores = cores;
                Assert.Equal(expected, await rust.Rows(sql));
                Assert.Equal(count, await rust.Count(sql));
                Assert.Equal(RustQueryEngine.EngineName, rust.LastEngine);
            }
        }
    }

    [Fact]
    public async Task Like_means_the_same_in_both_engines()
    {
        string[] texts = ["Lamp", "lamp", "Desk Lamp", "L", "", "aab", "aaab", "abab", "50% off", "a_b", "two\nlines", "é", "Λάμπα", "😀", "a😀b", "x.y", "mississippi"];
        var file = "n,x\n" + string.Concat(texts.Select((text, n) => $"{n},\"{text}\"\n"));
        (string Pattern, string[] Fits)[] cases =
        [
            ("Lamp", ["Lamp"]), ("%amp", ["Lamp", "lamp", "Desk Lamp"]), ("L%", ["Lamp", "L"]), ("%", [.. texts.Where(text => text != "")]),
            ("", []), ("_", ["L", "é", "😀"]), ("a_b", ["aab", "a_b", "a😀b"]), ("a%a%b", ["aab", "aaab", "abab"]),
            ("Λ_μπα", ["Λάμπα"]), ("two%lines", ["two\nlines"]), ("x.y", ["x.y"]), ("%iss%ip%", ["mississippi"]),
        ];
        foreach (var useRust in new[] { false, true })
        {
            if (useRust && !RustQueryEngine.IsAvailable) continue;
            using var bench = new Bench(useRust);
            await bench.Add("t.csv", file);
            foreach (var (pattern, fits) in cases)
            {
                Assert.Equal(fits, await bench.Rows($"SELECT x FROM t WHERE x LIKE '{pattern}'"));
                Assert.Equal(texts.Length - fits.Length, await bench.Count($"SELECT x FROM t WHERE x NOT LIKE '{pattern}'"));
            }
        }
    }

    [Fact]
    public async Task Quoted_cells_empty_cells_and_other_delimiters_come_out_the_same()
    {
        if (!RustQueryEngine.IsAvailable) return;
        const string orders = "id;note;qty\n1;\"said \"\"hi\"\"; twice\";5\n2;;\n3;\"two\nlines\";07\n\n4;ελληνικά;x\n";
        const string people = "id,name\n1,Ann\n3,\"Bo, Jr\"\n3,Cy\n5,Dee\n";
        const string sql = "SELECT o.id, o.note, o.qty, p.name FROM orders o LEFT JOIN people p ON o.id = p.id WHERE o.qty IS NULL OR o.qty > 4 OR o.qty = 'x'";
        var seen = new List<List<string>>();
        foreach (var useRust in new[] { false, true })
        {
            using var bench = new Bench(useRust);
            await bench.Add("orders.csv", orders);
            await bench.Add("people.csv", people);
            seen.Add(await bench.Rows(sql));
        }
        Assert.Equal(seen[0], seen[1]);
        // Row 4 drops out: its qty is text, and text against a number in an ordering rejects the row.
        Assert.Equal(4, seen[0].Count);
    }

    [Fact]
    public async Task A_run_notes_its_engine_and_cores_and_can_be_stopped()
    {
        using var bench = new Bench();
        await bench.Files.UseSamplesAsync(2_000_000, 2);
        var available = bench.Runs.ProposedCores.Available;

        var done = await bench.Runs.RunAsync(bench.Workspace, "SELECT c.ean FROM catalog c JOIN feed f ON c.ean = f.barcode", Math.Min(2, available), (_, _) => { }, default);
        Assert.Equal(RunState.Done, done.Run.State);
        Assert.InRange(done.Run.CoresUsed, 1, 2);
        Assert.NotNull(done.Run.Engine);

        using var stop = new CancellationTokenSource(TimeSpan.FromMilliseconds(30));
        var stopped = await bench.Runs.RunAsync(bench.Workspace, "SELECT c.ean FROM catalog c JOIN feed f ON c.ean = f.barcode", available, (_, _) => { }, stop.Token);
        Assert.Equal(RunState.Cancelled, stopped.Run.State);
        Assert.True(stopped.Run.RowsFound < done.Run.RowsFound);

        Assert.Throws<DomainException>(() => Cores.Of(available + 1, available));
        Assert.Equal(7, Cores.Propose(8).Count);
        Assert.Equal(2, Cores.Propose(2).Count);
        Assert.Equal(1, Cores.Propose(1).Count);
    }
}
