using System.IO.Compression;
using System.Text;
using StreamingSql.Application;
using StreamingSql.Domain.Files;
using StreamingSql.Infrastructure;
using StreamingSql.Infrastructure.Engine;
using StreamingSql.Infrastructure.Files;
using StreamingSql.Infrastructure.Licensing;

namespace StreamingSql.Tests;

/// <summary>A folder of its own for each test, with the real services on top of it.</summary>
public sealed class Bench : IDisposable
{
    public string Folder { get; } = Path.Combine(Path.GetTempPath(), "streaming-sql-tests", Guid.NewGuid().ToString("N"));
    public AppFolders Folders { get; }
    public WorkspaceService Files { get; }
    public RunService Runs { get; }
    public QuestionService Questions { get; }
    public FakeModel Model { get; } = new();
    public LicenseService Licenses { get; }
    /// <summary>A signing key made for the tests alone.</summary>
    public static (string PrivatePem, string PublicKey) Signing { get; } = SignedLicenses.NewSigningKey();
    public DateOnly Today { get; set; } = new(2026, 12, 6);

    /// <summary>The Rust engine when it is built, unless a test asks for the built-in one.</summary>
    public int Cores { get; set; } = 4;

    public Bench(bool rust = true)
    {
        Directory.CreateDirectory(Folder);
        Folders = new AppFolders(Path.Combine(Folder, "home"));
        Files = new WorkspaceService(new FileInspector(new ExcelSheets(Folders)), new SampleFiles(Folders));
        Runs = new RunService(new PreferredQueryEngine(rust), new ResultFiles(Folders), new ProcessMemory());
        Licenses = new LicenseService(new SignedLicenses(Signing.PublicKey), new LicenseFile(Folders), () => Today);
        Questions = new QuestionService(Model, Licenses);
    }

    public Workspace Workspace => Files.Workspace;
    public string? LastEngine { get; private set; }

    public string Write(string name, string text)
    {
        var path = Path.Combine(Folder, name);
        File.WriteAllText(path, text.Replace("\r\n", "\n"));
        return path;
    }

    public async Task<DataFile> Add(string name, string text) => await Files.AddAsync(Write(name, text));

    public async Task<List<string>> Rows(string sql)
    {
        var result = await Runs.RunAsync(Workspace, sql, Math.Min(Cores, Runs.ProposedCores.Available), (_, _) => { }, CancellationToken.None);
        Assert.True(result.Run.State == Domain.Runs.RunState.Done, result.Run.Problem);
        LastEngine = result.Run.Engine;
        return result.FirstRows.Select(row => string.Join("|", row.Select(cell => cell ?? "∅"))).ToList();
    }

    public async Task<long> Count(string sql)
    {
        var result = await Runs.RunAsync(Workspace, sql, Math.Min(Cores, Runs.ProposedCores.Available), (_, _) => { }, CancellationToken.None);
        Assert.True(result.Run.State == Domain.Runs.RunState.Done, result.Run.Problem);
        LastEngine = result.Run.Engine;
        return result.Run.RowsFound;
    }

    /// <summary>A minimal workbook with one sheet per name; cells are text, numbers or empty.</summary>
    public string Workbook(string name, params (string Sheet, object?[][] Rows)[] sheets)
    {
        var path = Path.Combine(Folder, name);
        using var zip = ZipFile.Open(path, ZipArchiveMode.Create);
        void Put(string entry, string xml)
        {
            using var writer = new StreamWriter(zip.CreateEntry(entry).Open(), new UTF8Encoding(false));
            writer.Write(xml);
        }
        var ids = Enumerable.Range(1, sheets.Length).ToList();
        Put("[Content_Types].xml", "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/>"
            + string.Concat(ids.Select(id => $"<Override PartName=\"/xl/worksheets/sheet{id}.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/>")) + "</Types>");
        Put("_rels/.rels", "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\"><Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>");
        Put("xl/workbook.xml", "<?xml version=\"1.0\" encoding=\"UTF-8\"?><workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>"
            + string.Concat(ids.Select(id => $"<sheet name=\"{sheets[id - 1].Sheet}\" sheetId=\"{id}\" r:id=\"rId{id}\"/>")) + "</sheets></workbook>");
        Put("xl/_rels/workbook.xml.rels", "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
            + string.Concat(ids.Select(id => $"<Relationship Id=\"rId{id}\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" Target=\"worksheets/sheet{id}.xml\"/>")) + "</Relationships>");
        foreach (var id in ids)
        {
            var xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?><worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>");
            var rows = sheets[id - 1].Rows;
            for (var r = 0; r < rows.Length; r++)
            {
                xml.Append($"<row r=\"{r + 1}\">");
                for (var c = 0; c < rows[r].Length; c++)
                {
                    var at = $"{(char)('A' + c)}{r + 1}";
                    switch (rows[r][c])
                    {
                        case null: break;
                        case string text: xml.Append($"<c r=\"{at}\" t=\"inlineStr\"><is><t>{System.Security.SecurityElement.Escape(text)}</t></is></c>"); break;
                        case var number: xml.Append($"<c r=\"{at}\"><v>{Convert.ToString(number, System.Globalization.CultureInfo.InvariantCulture)}</v></c>"); break;
                    }
                }
                xml.Append("</row>");
            }
            Put($"xl/worksheets/sheet{id}.xml", xml.Append("</sheetData></worksheet>").ToString());
        }
        return path;
    }

    public void Dispose()
    {
        try { Directory.Delete(Folder, true); }
        catch (IOException) { }
    }
}

public sealed class FakeModel : ILanguageModel
{
    public Queue<string> Answers { get; } = new();
    public List<IReadOnlyList<ChatMessage>> Asked { get; } = [];
    public bool Ready { get; set; } = true;
    public string Model => "fake";
    public void UseKey(string key) => Ready = true;

    public Task<string> CompleteAsync(IReadOnlyList<ChatMessage> messages, CancellationToken cancel)
    {
        Asked.Add(messages.ToList());
        return Task.FromResult(Answers.Dequeue());
    }
}
