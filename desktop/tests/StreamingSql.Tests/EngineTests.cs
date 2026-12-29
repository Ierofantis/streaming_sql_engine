using StreamingSql.Domain.Common;
using StreamingSql.Domain.Querying;
using StreamingSql.Domain.Runs;

namespace StreamingSql.Tests;

public class EngineTests
{
    private static async Task<Bench> Shop()
    {
        var bench = new Bench();
        await bench.Add("catalog.csv", "ean,name,price,stock\n1,Lamp,10.50,5\n2,Kettle,20,0\n3,\"Hose, 10m\",7.25,\n4,Drill,99.90,12\n");
        await bench.Add("feed.csv", "barcode;title;cost\n1;Lamp;10.50\n3;Hose;8.00\n3;Hose long;9.00\n9;Extra;1\n");
        await bench.Add("stock.csv", "ean\tplace\n3\tAthens\n");
        return bench;
    }

    [Fact]
    public async Task A_join_keeps_matching_rows_and_reads_any_delimiter()
    {
        using var bench = await Shop();
        Assert.Equal(["1|Lamp|10.50", "3|Hose, 10m|8.00", "3|Hose, 10m|9.00"],
            await bench.Rows("SELECT c.ean, c.name, f.cost FROM catalog c JOIN feed f ON c.ean = f.barcode"));
    }

    [Fact]
    public async Task A_left_join_keeps_every_row_and_finds_the_missing_ones()
    {
        using var bench = await Shop();
        Assert.Equal(["1|Lamp", "2|∅", "3|Hose", "3|Hose long", "4|∅"],
            await bench.Rows("SELECT catalog.ean, feed.title FROM catalog LEFT JOIN feed ON catalog.ean = feed.barcode"));
        Assert.Equal(["2", "4"],
            await bench.Rows("SELECT catalog.ean FROM catalog LEFT JOIN feed ON catalog.ean = feed.barcode WHERE feed.barcode IS NULL"));
        Assert.Equal(["9"],
            await bench.Rows("SELECT feed.barcode FROM feed LEFT JOIN catalog ON feed.barcode = catalog.ean WHERE catalog.ean IS NULL"));
    }

    [Fact]
    public async Task A_row_left_unmatched_survives_the_next_join()
    {
        using var bench = await Shop();
        const string chain = "SELECT f.barcode, c.ean, s.place FROM feed f LEFT JOIN catalog c ON f.barcode = c.ean LEFT JOIN stock s ON c.ean = s.ean";
        Assert.Equal(["1|1|∅", "3|3|Athens", "3|3|Athens", "9|∅|∅"], await bench.Rows(chain));
        Assert.Equal(["9"], await bench.Rows("SELECT f.barcode FROM feed f LEFT JOIN catalog c ON f.barcode = c.ean LEFT JOIN stock s ON c.ean = s.ean WHERE c.ean IS NULL"));
        Assert.Equal(2, await bench.Count(chain.Replace("LEFT JOIN stock", "JOIN stock")));
    }

    [Theory]
    [InlineData("price > 10", "1,2,4")]
    [InlineData("price >= 20 AND stock != 0", "4")]
    [InlineData("stock IS NULL OR stock < 1", "2,3")]
    [InlineData("stock IS NOT NULL", "1,2,4")]
    [InlineData("name IN ('Lamp', 'Drill')", "1,4")]
    [InlineData("NOT name = 'Lamp'", "2,3,4")]
    [InlineData("name > 'Hose'", "1,2,3")]
    [InlineData("name LIKE 'L%'", "1")]
    [InlineData("name LIKE 'l%'", "")]
    [InlineData("name NOT LIKE 'L%'", "2,3,4")]
    [InlineData("NOT name LIKE '_amp'", "2,3,4")]
    [InlineData("stock LIKE '%'", "1,2,4")]
    [InlineData("stock NOT LIKE '%'", "3")]
    [InlineData("stock < 6", "1,2")]
    [InlineData("ean NOT IN (1, 2)", "3,4")]
    [InlineData("(ean = 1 OR ean = 4) AND price < 50", "1")]
    public async Task Where_reads_numbers_as_numbers_and_empty_cells_as_null(string where, string expected)
    {
        using var bench = await Shop();
        Assert.Equal(expected, string.Join(",", await bench.Rows($"SELECT ean FROM catalog WHERE {where}")));
    }

    [Fact]
    public async Task Columns_of_two_files_are_compared_as_text()
    {
        using var bench = await Shop();
        Assert.Equal(["3|7.25|8.00", "3|7.25|9.00"],
            await bench.Rows("SELECT c.ean, c.price, f.cost FROM catalog c JOIN feed f ON c.ean = f.barcode WHERE c.price != f.cost"));
    }

    [Fact]
    public async Task Star_shows_every_column_and_says_which_file_a_shared_name_is_from()
    {
        using var bench = await Shop();
        var result = await bench.Runs.RunAsync(bench.Workspace, "SELECT * FROM catalog JOIN stock ON catalog.ean = stock.ean", 2, (_, _) => { }, default);
        Assert.Equal(["catalog_ean", "name", "price", "stock", "stock_ean", "place"], result.Columns);
        Assert.Equal(1, result.Run.RowsFound);
    }

    [Theory]
    [InlineData("SELECT ean FROM catalog ORDER BY ean", "ORDER BY is not supported")]
    [InlineData("SELECT COUNT(ean) FROM catalog", "Functions such as COUNT()")]
    [InlineData("SELECT ean FROM nothing", "There is no file named nothing. Your files are: catalog, feed, stock.")]
    [InlineData("SELECT catalog.colour FROM catalog", "catalog has no column named colour. Its columns are: ean, name, price, stock.")]
    [InlineData("SELECT ean FROM catalog JOIN stock ON catalog.ean = stock.ean", "ean is a column of more than one file. Write catalog.ean or stock.ean.")]
    [InlineData("SELECT catalog.ean, stock.ean FROM catalog JOIN stock ON catalog.ean = stock.ean", "Two columns of the result are both named ean")]
    [InlineData("SELECT name FROM catalog JOIN feed ON catalog.ean = catalog.name", "must compare one of its own columns")]
    [InlineData("SELECT name FROM catalog WHERE price + 1 > 2", "Arithmetic")]
    [InlineData("SELECT name FROM catalog WHERE name = 'x", "never closed")]
    [InlineData("SELECT name FROM catalog WHERE name LIKE 5", "LIKE needs a pattern in single quotes")]
    [InlineData("SELECT name FROM catalog WHERE 'x' LIKE 'x'", "LIKE tests a column")]
    [InlineData("SELECT name FROM catalog WHERE name LIKE '5!%' ESCAPE '!'", "ESCAPE is not supported")]
    [InlineData("DELETE FROM catalog", "DELETE is not supported")]
    [InlineData("", "Write a query first.")]
    public async Task A_query_that_cannot_run_says_why(string sql, string reason)
    {
        using var bench = await Shop();
        var check = bench.Questions.Check(bench.Workspace, sql);
        Assert.False(check.Ok);
        Assert.Contains(reason, check.Message);
        await Assert.ThrowsAnyAsync<DomainException>(() => bench.Runs.RunAsync(bench.Workspace, sql, 2, (_, _) => { }, default));
        Assert.Empty(bench.Runs.History);
    }

    [Fact]
    public async Task A_run_writes_every_row_to_a_file_and_is_kept_in_the_history()
    {
        using var bench = await Shop();
        var samples = 0;
        var result = await bench.Runs.RunAsync(bench.Workspace, "SELECT ean, name FROM catalog", 2, (_, _) => samples++, default);
        Assert.Equal(RunState.Done, result.Run.State);
        Assert.Equal(4, result.Run.RowsFound);
        Assert.True(samples >= 1);
        Assert.Equal(["ean,name", "1,Lamp", "2,Kettle", "3,\"Hose, 10m\"", "4,Drill"], File.ReadAllLines(result.ResultPath!));
        Assert.Same(result.Run, Assert.Single(bench.Runs.History));
        Assert.Throws<DomainException>(() => result.Run.Finish(TimeSpan.Zero, 0, "test", 1));
    }

    [Fact]
    public async Task A_cancelled_run_ends_as_cancelled()
    {
        using var bench = new Bench();
        await bench.Files.UseSamplesAsync(60_000, 2);
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        var result = await bench.Runs.RunAsync(bench.Workspace, "SELECT catalog.ean FROM catalog JOIN feed ON catalog.ean = feed.barcode", 2, (_, _) => { }, cancel.Token);
        Assert.Equal(RunState.Cancelled, result.Run.State);
        Assert.Null(result.ResultPath);
    }

    [Fact]
    public async Task The_sample_files_differ_in_known_ways()
    {
        using var bench = new Bench();
        await bench.Files.UseSamplesAsync(1000, 4);
        Assert.Equal(["catalog", "feed", "warehouse", "webshop"], bench.Workspace.Files.Select(file => file.Name.Value));
        Assert.Equal(1000, bench.Workspace.Files[0].RowCount);
        Assert.Equal(40, await bench.Count("SELECT catalog.ean FROM catalog LEFT JOIN feed ON catalog.ean = feed.barcode WHERE feed.barcode IS NULL"));
        Assert.Equal(20, await bench.Count("SELECT feed.barcode FROM feed LEFT JOIN catalog ON feed.barcode = catalog.ean WHERE catalog.ean IS NULL"));
        Assert.Equal(50, await bench.Count("SELECT catalog.ean FROM catalog LEFT JOIN warehouse ON catalog.ean = warehouse.ean WHERE warehouse.ean IS NULL"));
        Assert.Equal(57, await bench.Count("SELECT catalog.ean FROM catalog JOIN warehouse ON catalog.ean = warehouse.ean WHERE catalog.stock != warehouse.on_hand"));
        Assert.Equal(10, await bench.Count("SELECT webshop.ean FROM webshop LEFT JOIN catalog ON webshop.ean = catalog.ean WHERE catalog.ean IS NULL"));
        Assert.True(await bench.Count("SELECT catalog.ean FROM catalog JOIN feed ON catalog.ean = feed.barcode JOIN warehouse ON catalog.ean = warehouse.ean JOIN webshop ON catalog.ean = webshop.ean") > 700);
    }
}
