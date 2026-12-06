using System.Globalization;
using StreamingSql.Application;
using StreamingSql.Infrastructure.Csv;

namespace StreamingSql.Infrastructure;

/// <summary>
/// Made-up files about the same products, with known differences so that every
/// comparison has something to find: a shop's catalog, a supplier's price list,
/// a warehouse's stock count and a web shop's listing.
///
/// Of the catalog, 4% is missing from the supplier and 3% has another price
/// there; the supplier has 2% products of its own. The warehouse never counted
/// 5% and disagrees on the stock of 6%. The web shop lists 90%, 2% of them at
/// another price, plus 1% of its own.
/// </summary>
public sealed class SampleFiles(AppFolders folders) : ISampleFiles
{
    private static readonly string[] Brands = ["Aldera", "Brontis", "Calyx", "Dorvik", "Elmar", "Fenwick", "Galdo", "Hestia", "Ionis", "Jurek"];
    private static readonly string[] Categories = ["Audio", "Cables", "Storage", "Lighting", "Kitchen", "Garden", "Tools", "Office", "Toys", "Sport"];
    private static readonly string[] Nouns = ["Speaker", "Adapter", "Drive", "Lamp", "Kettle", "Hose", "Drill", "Stapler", "Puzzle", "Bottle"];
    private static readonly string[] Suppliers = ["Nordwind Trading", "Meridian Supply", "Kastro Wholesale"];
    private static readonly string[] Warehouses = ["Athens", "Patras", "Volos", "Heraklion"];

    private const long EanBase = 5_200_000_000_000;

    /// <summary>Bytes a row takes in each file, measured on files this class wrote.</summary>
    private static readonly double[] BytesPerRow = [66, 56.5, 33.5, 38];

    public long EstimateBytes(int rows, int files) => (long)(BytesPerRow.Take(Math.Clamp(files, 2, 4)).Sum() * rows);

    public long FreeBytes => new DriveInfo(Path.GetPathRoot(Path.GetFullPath(folders.Samples))!).AvailableFreeSpace;

    public IReadOnlyList<SampleFile> Create(int rows, int files, IProgress<double>? progress, CancellationToken cancel)
    {
        rows = Math.Max(1000, rows);
        files = Math.Clamp(files, 2, 4);
        var folder = folders.Samples;
        var written = new List<SampleFile>();

        // Files of other sizes go first: large ones would fill the disk for nothing.
        foreach (var old in Directory.GetFiles(folder))
        {
            if (Path.GetFileName(old).EndsWith($"_{rows}.csv", StringComparison.Ordinal)) continue;
            try { File.Delete(old); }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
        string[] names = [$"catalog_{rows}.csv", $"supplier_feed_{rows}.csv", $"warehouse_stock_{rows}.csv", $"web_shop_{rows}.csv"];
        var missing = Enumerable.Range(0, files).Where(at => !File.Exists(Path.Combine(folder, names[at]))).ToList();
        var needed = (long)(missing.Sum(at => BytesPerRow[at]) * rows * 1.05);
        if (needed > FreeBytes)
            throw new IOException($"The files need about {needed / 1e9:0.#} GB and the disk has {FreeBytes / 1e9:0.#} GB free. Pick fewer rows.");
        long done = 0;
        var all = Math.Max(1, missing.Count) * (long)rows;
        void Wrote(long count)
        {
            done += count;
            progress?.Report(Math.Min(1.0, (double)done / all));
        }
        Tick = Wrote;

        written.Add(Once("catalog", Path.Combine(folder, $"catalog_{rows}.csv"), ["ean", "sku", "name", "brand", "category", "price", "stock"],
            write =>
            {
                for (long i = 0; i < rows; i++)
                    write([Ean(i), $"SKU-{i:00000000}", Name(i), Brands[i % 10], Categories[i / 7 % 10], Money(Price(i)), (i * 13 % 250).ToString()]);
            }, cancel));

        written.Add(Once("feed", Path.Combine(folder, $"supplier_feed_{rows}.csv"), ["barcode", "title", "supplier_price", "qty", "supplier"],
            write =>
            {
                long total = rows + rows / 50;
                var step = CoprimeStep(total);
                for (long n = 0; n < total; n++)
                {
                    var i = (n * step + 7) % total;
                    if (i < rows && i % 25 == 3) continue;                    // the supplier does not list it
                    var price = Price(i);
                    if (i % 33 == 5) price = Math.Round(price * 1.08m + 0.5m, 2);   // the supplier changed the price
                    write([Ean(i), Name(i), Money(price), (i * 29 % 400).ToString(), Suppliers[i % 3]]);
                }
            }, cancel));

        if (files >= 3)
        {
            written.Add(Once("warehouse", Path.Combine(folder, $"warehouse_stock_{rows}.csv"), ["ean", "warehouse", "on_hand", "counted"],
                write =>
                {
                    var step = CoprimeStep(rows);
                    for (long n = 0; n < rows; n++)
                    {
                        var i = (n * step + 11) % rows;
                        if (i % 20 == 7) continue;                            // never counted
                        var stock = i * 13 % 250 + (i % 17 == 4 ? 3 : 0);     // the count found more
                        write([Ean(i), Warehouses[i % 4], stock.ToString(), $"2024-11-{1 + i % 28:00}"]);
                    }
                }, cancel));
        }

        if (files >= 4)
        {
            written.Add(Once("webshop", Path.Combine(folder, $"web_shop_{rows}.csv"), ["ean", "title", "web_price", "visible"],
                write =>
                {
                    long total = rows + rows / 100;
                    var step = CoprimeStep(total);
                    for (long n = 0; n < total; n++)
                    {
                        var i = (n * step + 3) % total;
                        if (i < rows && i % 10 == 9) continue;                // not on the web shop
                        var price = Price(i);
                        if (i % 50 == 11) price = Math.Round(price * 0.95m, 2);   // a web-only discount
                        write([Ean(i), Name(i), Money(price), i % 40 != 0 ? "yes" : "no"]);
                    }
                }, cancel));
        }
        return written;
    }

    /// <summary>Writes the file unless it is already there from an earlier time.</summary>
    private Action<long> Tick { get; set; } = _ => { };

    private SampleFile Once(string name, string path, string[] header, Action<Action<string[]>> rows, CancellationToken cancel)
    {
        if (File.Exists(path)) return new SampleFile(name, path);
        var partial = path + ".part";
        try
        {
            using var writer = new CsvWriter(partial);
            writer.Write(header);
            long count = 0;
            rows(row =>
            {
                if ((++count & 0x3FFF) == 0)
                {
                    cancel.ThrowIfCancellationRequested();
                    Tick(0x4000);
                }
                writer.Write(row);
            });
        }
        catch
        {
            try { File.Delete(partial); }
            catch (IOException) { }
            throw;
        }
        File.Move(partial, path, overwrite: true);
        return new SampleFile(name, path);
    }

    private static long CoprimeStep(long n)
    {
        var step = (long)(n * 0.6180339887) | 1;
        while (Gcd(step, n) != 1) step += 2;
        return step;
    }

    private static long Gcd(long a, long b) => b == 0 ? a : Gcd(b, a % b);

    private static string Ean(long i) => (EanBase + i).ToString();

    private static decimal Price(long i) => 4.9m + i * 37 % 19_900 / 100m;

    private static string Money(decimal price) => price.ToString("0.00", CultureInfo.InvariantCulture);

    private static string Name(long i) => $"{Brands[i % 10]} {Nouns[i / 10 % 10]} {100 + i % 900}";
}
