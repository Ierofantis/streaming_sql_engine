using System.Diagnostics;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Files;

namespace StreamingSql.Tests;

public class SampleSizeTests
{
    [Theory]
    [InlineData("200,000", 200_000)]
    [InlineData("3000000", 3_000_000)]
    [InlineData("1.000.000", 1_000_000)]
    [InlineData("25 million", 25_000_000)]
    [InlineData("2.5m", 2_500_000)]
    [InlineData("2,5 Million rows", 2_500_000)]
    [InlineData("500k", 500_000)]
    [InlineData("1 billion", 1_000_000_000)]
    [InlineData(" 7_500_000 rows each ", 7_500_000)]
    public void A_size_is_read_as_people_write_it(string text, int rows) => Assert.Equal(rows, SampleSize.Parse(text).Rows);

    [Theory]
    [InlineData("")]
    [InlineData("many")]
    [InlineData("999")]
    [InlineData("2 billion")]
    [InlineData("-5 million")]
    [InlineData("99999999999999999999")]
    public void A_size_out_of_range_or_not_a_number_is_refused(string text) => Assert.Throws<DomainException>(() => SampleSize.Parse(text));

    [Fact]
    public async Task Files_of_another_size_are_cleared_and_the_estimate_is_close()
    {
        using var bench = new Bench();
        var shares = new List<double>();
        await bench.Files.UseSamplesAsync(30_000, 4, new Collect(shares));
        var (disk, free) = bench.Files.SampleEstimate(SampleSize.Of(30_000), 4);
        var actual = bench.Workspace.Files.Sum(file => file.SizeBytes);
        Assert.InRange((double)disk / actual, 0.9, 1.1);
        Assert.True(free > disk);
        Assert.NotEmpty(shares);
        Assert.All(shares, share => Assert.InRange(share, 0, 1));

        await bench.Files.UseSamplesAsync(2_000, 2);
        Assert.Equal(2, Directory.GetFiles(bench.Folders.Samples).Length);
    }

    [Fact]
    public async Task Stopping_leaves_no_half_written_file()
    {
        using var bench = new Bench();
        using var stop = new CancellationTokenSource();
        var task = bench.Files.UseSamplesAsync(40_000_000, 2, new Collect([], () => stop.Cancel()), stop.Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
        Assert.Empty(Directory.GetFiles(bench.Folders.Samples));
        Assert.Empty(bench.Workspace.Files);
    }

    [Fact]
    public async Task Timing_of_a_large_size()
    {
        if (Environment.GetEnvironmentVariable("TIMING_ROWS") is not { } rows) return;
        using var bench = new Bench();
        var clock = Stopwatch.StartNew();
        await bench.Files.UseSamplesAsync(int.Parse(rows), 4);
        var written = clock.Elapsed;
        var count = await bench.Count("SELECT c.ean FROM catalog c JOIN feed f ON c.ean = f.barcode WHERE c.price != f.supplier_price");
        File.WriteAllText(Environment.GetEnvironmentVariable("TIMING_OUT")!,
            $"{rows} rows x 4: written and read in {written.TotalSeconds:0.0} s, {bench.Workspace.Files.Sum(f => f.SizeBytes) / 1e9:0.00} GB; two-file query {count} rows in {(clock.Elapsed - written).TotalSeconds:0.0} s");
    }

    private sealed class Collect(List<double> shares, Action? first = null) : IProgress<double>
    {
        public void Report(double value)
        {
            lock (shares) shares.Add(value);
            first?.Invoke();
        }
    }
}
