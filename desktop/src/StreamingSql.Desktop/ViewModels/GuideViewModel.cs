using System.Collections.ObjectModel;
using System.Windows;
using System.Windows.Input;
using StreamingSql.Application;

namespace StreamingSql.Desktop.ViewModels;

/// <summary>A part of the guide: a heading, a few sentences and, for most, code to copy.</summary>
public sealed class GuideSection : Observable
{
    private bool _copied;

    public GuideSection(string heading, string text, string? code = null)
    {
        Heading = heading;
        Text = text;
        Code = code;
        Copy = new Command(() =>
        {
            try
            {
                Clipboard.SetText(Code ?? "");
                Copied = true;
            }
            catch (System.Runtime.InteropServices.ExternalException)
            {
            }
        });
    }

    public string Heading { get; }
    public string Text { get; }
    public string? Code { get; }
    public bool HasCode => Code is not null;
    public ICommand Copy { get; }
    public bool Copied { get => _copied; private set { Set(ref _copied, value); Changed(nameof(CopyLabel)); } }
    public string CopyLabel => Copied ? "Copied" : "Copy";
}

/// <summary>"Do it in Python": the same three steps with the streaming-sql-engine library.</summary>
public sealed class GuideViewModel(ShellViewModel shell)
{
    public ObservableCollection<GuideSection> Sections { get; } = [];

    public void Refresh()
    {
        Sections.Clear();
        var workspace = shell.Workspace;
        if (workspace.Files.Count > 0 && shell.Question.SqlOk)
        {
            Sections.Add(new GuideSection("Your current question, as a script",
                "This is what you have on screen right now: your files and your query. Save it as a .py file and run it.",
                PythonScript.For(workspace, shell.Question.Sql)));
        }

        Sections.Add(new GuideSection("Install",
            "The library is on PyPI.",
            "pip install streaming-sql-engine"));

        Sections.Add(new GuideSection("1 · Files become tables",
            "Give each file a short name. CSV files are read where they are. For an Excel workbook, say which sheet; without one, the first sheet is used.",
            """
            from streaming_sql_engine import Engine

            engine = Engine()
            engine.register_file("catalog", "catalog.csv")
            engine.register_file("feed", "supplier_feed.csv")
            engine.register_file("warehouse", "stock.xlsx", sheet="On hand")
            """));

        Sections.Add(new GuideSection("2 · The question is a query",
            "Four questions cover most comparisons. Every value in a file is text and an empty cell is NULL; compare with a bare number to compare as a number.",
            """
            # Rows found in both files
            SELECT catalog.ean, catalog.name, feed.supplier_price
            FROM catalog
            JOIN feed ON catalog.ean = feed.barcode

            # Rows of one file that are missing from another
            SELECT catalog.ean, catalog.name
            FROM catalog
            LEFT JOIN feed ON catalog.ean = feed.barcode
            WHERE feed.barcode IS NULL

            # Rows where two columns differ
            SELECT catalog.ean, catalog.price, feed.supplier_price
            FROM catalog
            JOIN feed ON catalog.ean = feed.barcode
            WHERE catalog.price != feed.supplier_price

            # More than two files: rows of the catalog missing from the supplier or from the warehouse
            SELECT catalog.ean, catalog.name
            FROM catalog
            LEFT JOIN feed ON catalog.ean = feed.barcode
            LEFT JOIN warehouse ON catalog.ean = warehouse.ean
            WHERE (feed.barcode IS NULL OR warehouse.ean IS NULL)
            """));

        Sections.Add(new GuideSection("3 · The result arrives row by row",
            "A query returns rows as they are found, so a result larger than memory is no problem. Write them to a file, or stop early.",
            """
            import csv

            rows = engine.query(sql)
            with open("result.csv", "w", newline="", encoding="utf-8") as out:
                writer = None
                for row in rows:
                    if writer is None:
                        writer = csv.DictWriter(out, fieldnames=list(row))
                        writer.writeheader()
                    writer.writerow(row)
            """));

        Sections.Add(new GuideSection("What a query can say",
            "SELECT columns, FROM one file, JOIN or LEFT JOIN more files on one equality each, and WHERE with =, !=, <, >, <=, >=, AND, OR, NOT, IN, LIKE and IS NULL. " +
            "catalog.name LIKE '%lamp%' finds the names that contain lamp: % is any text, _ is one character, and upper and lower case differ. NOT LIKE also keeps empty cells. " +
            "There are no totals, no sorting and no fuzzy matching: the engine reads the first file from start to end, looks the other files up by their matching column, " +
            "and hands on each row the moment it is found."));
    }
}
