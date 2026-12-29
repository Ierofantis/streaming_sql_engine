using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;
using StreamingSql.Domain.Questions;

namespace StreamingSql.Tests;

public class QuestionTests
{
    private static async Task<(Bench Bench, Comparison Comparison)> Four()
    {
        var bench = new Bench();
        await bench.Files.UseSamplesAsync(1000, 4);
        return (bench, bench.Questions.Begin(bench.Workspace));
    }

    private static ColumnRef Col(string table, string column) => new(TableName.Of(table), column);

    [Fact]
    public async Task The_files_are_matched_on_the_columns_that_hold_the_same_thing()
    {
        var (bench, comparison) = await Four();
        using var _ = bench;
        Assert.Equal(["catalog.ean = feed.barcode", "catalog.ean = warehouse.ean", "catalog.ean = webshop.ean"],
            comparison.Links.Select(link => $"{link.Left} = {link.Right}"));
        var alike = comparison.LookAlikes.Select(pair => $"{pair.A} ~ {pair.B}").ToList();
        Assert.Contains("catalog.price ~ feed.supplier_price", alike);
        Assert.Contains("catalog.stock ~ warehouse.on_hand", alike);
        Assert.Contains("catalog.price ~ webshop.web_price", alike);
        Assert.Contains("feed.qty ~ warehouse.on_hand", alike);
        Assert.Contains("feed.supplier_price ~ webshop.web_price", alike);
    }

    [Fact]
    public async Task The_comparison_writes_the_query_for_each_choice()
    {
        var (bench, comparison) = await Four();
        using var _ = bench;
        Assert.StartsWith("SELECT catalog.ean, catalog.sku, catalog.name, catalog.brand,", comparison.ToSql());
        Assert.EndsWith("FROM catalog\nJOIN feed ON catalog.ean = feed.barcode\nJOIN warehouse ON catalog.ean = warehouse.ean\nJOIN webshop ON catalog.ean = webshop.ean", comparison.ToSql());

        comparison.ShowRows(RowChoice.MissingFromOthers);
        Assert.Equal("SELECT catalog.ean, catalog.sku, catalog.name, catalog.brand\nFROM catalog\n" +
            "LEFT JOIN feed ON catalog.ean = feed.barcode\nLEFT JOIN warehouse ON catalog.ean = warehouse.ean\nLEFT JOIN webshop ON catalog.ean = webshop.ean\n" +
            "WHERE feed.barcode IS NULL AND warehouse.ean IS NULL AND webshop.ean IS NULL", comparison.ToSql());

        comparison.ToggleMissingFrom(TableName.Of("webshop"));
        comparison.MissingFromAnyOf(true);
        Assert.EndsWith("WHERE (feed.barcode IS NULL OR warehouse.ean IS NULL)", comparison.ToSql());

        comparison.ChooseMain(TableName.Of("feed"));
        comparison.ToggleMissingFrom(TableName.Of("warehouse"));
        comparison.ToggleMissingFrom(TableName.Of("webshop"));
        Assert.Equal("SELECT feed.barcode, feed.title, feed.supplier_price, feed.qty\nFROM feed\n" +
            "LEFT JOIN catalog ON feed.barcode = catalog.ean\nLEFT JOIN warehouse ON catalog.ean = warehouse.ean\nLEFT JOIN webshop ON catalog.ean = webshop.ean\n" +
            "WHERE catalog.ean IS NULL", comparison.ToSql());
        Assert.Equal(20, await bench.Count(comparison.ToSql()));

        comparison.ToggleMissingFrom(TableName.Of("catalog"));          // the last one stays
        Assert.Equal([TableName.Of("catalog")], comparison.MissingFrom);
        Assert.Throws<DomainException>(() => comparison.ToggleMissingFrom(TableName.Of("feed")));
    }

    [Fact]
    public async Task A_suggestion_becomes_a_condition_with_both_columns_in_the_result()
    {
        var (bench, comparison) = await Four();
        using var _ = bench;
        comparison.ShowRows(RowChoice.MissingFromOthers);
        var pair = comparison.LookAlikes.First(p => p.A.Column == "stock" && p.B.Column == "on_hand");
        comparison.CompareColumns(pair);
        Assert.True(comparison.IsCompared(pair));
        Assert.Equal(RowChoice.InEveryFile, comparison.Show);
        var sql = comparison.ToSql();
        Assert.Contains("catalog.stock", sql.Split('\n')[0]);
        Assert.Contains("warehouse.on_hand", sql.Split('\n')[0]);
        Assert.EndsWith("WHERE catalog.stock != warehouse.on_hand", sql);
        Assert.True(bench.Questions.Check(bench.Workspace, sql).Ok);
        Assert.True(await bench.Count(sql) > 30);
    }

    [Fact]
    public async Task Conditions_are_written_as_the_person_means_them()
    {
        var (bench, comparison) = await Four();
        using var _ = bench;
        comparison.AddCondition();
        comparison.ChangeCondition(0, new Condition(Col("catalog", "price"), Test.Greater, Value: "100"));
        comparison.AddCondition();
        comparison.ChangeCondition(1, new Condition(Col("catalog", "brand"), Test.Same, Value: "O'Neil"));
        comparison.AddCondition();
        comparison.ChangeCondition(2, new Condition(Col("feed", "qty"), Test.Empty));
        comparison.AddCondition();                                       // unfinished: no value yet
        Assert.EndsWith("WHERE catalog.price > 100 AND catalog.brand = 'O''Neil' AND feed.qty IS NULL", comparison.ToSql());
        comparison.KeepRowWhenAny(true);
        Assert.EndsWith("WHERE catalog.price > 100 OR catalog.brand = 'O''Neil' OR feed.qty IS NULL", comparison.ToSql());
        comparison.RemoveCondition(1);
        comparison.ShowRows(RowChoice.MissingFromOthers);
        Assert.EndsWith("AND webshop.ean IS NULL AND (catalog.price > 100 OR feed.qty IS NULL)", comparison.ToSql());
        Assert.True(bench.Questions.Check(bench.Workspace, comparison.ToSql()).Ok);
    }

    [Theory]
    [InlineData(Test.Contains, "O'Neil", "LIKE '%O''Neil%'")]
    [InlineData(Test.Lacks, "10", "NOT LIKE '%10%'")]
    [InlineData(Test.StartsWith, "Al", "LIKE 'Al%'")]
    [InlineData(Test.EndsWith, "ra", "LIKE '%ra'")]
    public async Task A_search_inside_text_is_written_with_like(Test test, string value, string written)
    {
        var (bench, comparison) = await Four();
        using var _ = bench;
        comparison.AddCondition();
        comparison.ChangeCondition(0, new Condition(Col("catalog", "brand"), test, Value: value));
        Assert.EndsWith($"WHERE catalog.brand {written}", comparison.ToSql());
        Assert.True(bench.Questions.Check(bench.Workspace, comparison.ToSql()).Ok);
        comparison.ChangeCondition(0, new Condition(Col("catalog", "brand"), test));   // unfinished: no value yet
        Assert.DoesNotContain("WHERE", comparison.ToSql());
    }

    [Fact]
    public async Task Two_chosen_columns_with_the_same_name_get_different_names_and_odd_names_are_quoted()
    {
        using var bench = new Bench();
        await bench.Add("a.csv", "id,unit price\n1,5\n");
        await bench.Add("b.csv", "id,unit price\n1,6\n");
        var comparison = bench.Questions.Begin(bench.Workspace);
        Assert.Equal("SELECT a.id, a.`unit price` AS a_unit_price, b.`unit price` AS b_unit_price\nFROM a\nJOIN b ON a.id = b.id", comparison.ToSql());
        comparison.ToggleColumn(Col("b", "id"));
        Assert.StartsWith("SELECT a.id AS a_id, ", comparison.ToSql());
        Assert.EndsWith("b.id AS b_id\nFROM a\nJOIN b ON a.id = b.id", comparison.ToSql());
        Assert.Equal(["1|5|6|1"], await bench.Rows(comparison.ToSql()));
    }

    [Fact]
    public async Task The_workspace_keeps_names_apart_and_stops_at_twelve_files()
    {
        using var bench = new Bench();
        var first = await bench.Add("Price List 2024.csv", "id\n1\n");
        Assert.Equal("price_list_2024", first.Name.Value);
        var second = await bench.Files.AddAsync(bench.Write(Path.Combine("sub", "..", "price list 2024.tsv"), "id\tx\n1\t2\n"));
        Assert.Equal("price_list_2024_2", second.Name.Value);
        Assert.Throws<DomainException>(() => bench.Files.Rename(second.Id, "PRICE_LIST_2024"));
        Assert.Throws<DomainException>(() => bench.Files.Rename(second.Id, "select"));
        Assert.Throws<DomainException>(() => bench.Files.Rename(second.Id, "2nd file"));
        bench.Files.Rename(second.Id, "other");
        Assert.Equal(1, await bench.Count("SELECT other.x FROM other JOIN price_list_2024 p ON other.id = p.id"));
        await Assert.ThrowsAsync<DomainException>(() => bench.Files.AddAsync(Path.Combine(bench.Folder, "nowhere.csv")));
        await Assert.ThrowsAsync<DomainException>(() => bench.Files.AddAsync(bench.Write("notes.pdf", "x")));
        for (var n = 3; n <= Workspace.MaxFiles; n++) await bench.Add($"f{n}.csv", "id\n1\n");
        var full = await Assert.ThrowsAsync<DomainException>(() => bench.Add("one_more.csv", "id\n1\n"));
        Assert.Contains("up to 12 files", full.Message);
    }

    [Fact]
    public async Task A_sheet_of_a_workbook_is_a_table()
    {
        using var bench = new Bench();
        var book = bench.Workbook("stock.xlsx",
            ("Notes", [["just a note"]]),
            ("On hand", [[null, null], ["ean", "on hand", null], ["3", 12.0, null], [null, null, null], ["4", 0.5, "x"]]));
        var file = await bench.Files.AddAsync(book);
        Assert.Equal(["Notes", "On hand"], file.Sheets);
        Assert.Equal("Notes", file.Location.Sheet);
        file = await bench.Files.ChooseSheetAsync(file.Id, "On hand");
        Assert.Equal(["ean", "on hand"], file.Columns);
        Assert.Equal(2, file.RowCount);
        Assert.Equal(["3|12", "4|0.5"], await bench.Rows("SELECT ean, `on hand` FROM stock"));
        Assert.Contains("engine.register_file(\"stock\", r\"" + book + "\", sheet=\"On hand\")", PythonScript.For(bench.Workspace, "SELECT ean FROM stock", home: ""));
        // A file in the user's own folder is written without the user's name.
        var shared = PythonScript.For(bench.Workspace, "SELECT ean FROM stock", home: Path.GetDirectoryName(book)!);
        Assert.StartsWith("import os", shared);
        Assert.Contains("engine.register_file(\"stock\", os.path.expanduser(r\"~\\stock.xlsx\"), sheet=\"On hand\")", shared);
        Assert.DoesNotContain(Path.GetDirectoryName(book)!, shared);
        await Assert.ThrowsAsync<DomainException>(() => bench.Files.ChooseSheetAsync(file.Id, "Nope"));
    }

    [Fact]
    public async Task A_question_in_words_becomes_a_query_and_a_refused_query_goes_back_with_the_reason()
    {
        var (bench, comparison) = await Four();
        using var _ = bench;
        bench.Questions.Activate(Infrastructure.Licensing.SignedLicenses.Issue(new Domain.Licensing.License("Tests", null), Bench.Signing.PrivatePem));
        bench.Model.Answers.Enqueue("```sql\nSELECT ean FROM catalog ORDER BY ean;\n```");
        bench.Model.Answers.Enqueue("SELECT c.ean FROM catalog c LEFT JOIN feed f ON c.ean = f.barcode WHERE f.barcode IS NULL");
        var answer = await bench.Questions.AskAsync(bench.Workspace, "catalog products the supplier does not have");
        Assert.Null(answer.Problem);
        Assert.Equal(2, answer.Attempts);
        Assert.Equal("SELECT c.ean\nFROM catalog c\nLEFT JOIN feed f ON c.ean = f.barcode\nWHERE f.barcode IS NULL", answer.Sql);
        Assert.Contains("- feed: barcode, title, supplier_price, qty, supplier", bench.Model.Asked[0][1].Content);
        Assert.DoesNotContain("5200000000000", string.Concat(bench.Model.Asked.SelectMany(messages => messages).Select(message => message.Content)));
        Assert.Contains("ORDER BY is not supported", bench.Model.Asked[1][3].Content);

        bench.Model.Answers.Enqueue("CANNOT: totals are not supported; list the rows instead.");
        var refused = await Assert.ThrowsAsync<AskException>(() => bench.Questions.AskAsync(bench.Workspace, "total stock per brand"));
        Assert.StartsWith("totals are not supported", refused.Message);

        Assert.Equal("Rows where catalog's price differs from feed's supplier_price", bench.Questions.Examples(comparison)[0]);
        Assert.Contains("Rows of catalog that are in none of the other files", bench.Questions.Examples(comparison));
    }
}
