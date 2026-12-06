using StreamingSql.Application;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Licensing;
using StreamingSql.Infrastructure.Licensing;

namespace StreamingSql.Tests;

public class LicenseTests
{
    private const string Catalog = "ean,name\n1,Lamp\n";

    private static string Key(string holder, DateOnly? expires = null) =>
        SignedLicenses.Issue(new License(holder, expires), Bench.Signing.PrivatePem);

    [Fact]
    public async Task Without_a_license_nothing_is_asked_of_the_model()
    {
        using var bench = new Bench();
        await bench.Add("catalog.csv", Catalog);

        Assert.False(bench.Questions.CanAsk);
        Assert.Contains("licensed edition", bench.Questions.LicenseProblem);
        var refused = await Assert.ThrowsAsync<AskException>(() => bench.Questions.AskAsync(bench.Workspace, "all lamps"));
        Assert.Contains("licensed edition", refused.Message);
        Assert.Empty(bench.Model.Asked);
    }

    [Fact]
    public async Task The_rest_of_the_app_works_without_a_license()
    {
        using var bench = new Bench();
        await bench.Add("catalog.csv", Catalog);

        Assert.True(bench.Questions.Check(bench.Workspace, bench.Questions.Begin(bench.Workspace).ToSql()).Ok);
        Assert.Equal(1, await bench.Count("SELECT c.ean FROM catalog c"));
    }

    [Fact]
    public async Task A_genuine_key_turns_asking_on_and_is_remembered()
    {
        using var bench = new Bench();
        await bench.Add("catalog.csv", Catalog);

        var license = bench.Questions.Activate("  " + Key("Acme Ltd", new DateOnly(2027, 1, 31)) + "\n");
        Assert.Equal("Licensed to Acme Ltd until 31 January 2027", license.Describe());
        Assert.True(bench.Questions.CanAsk);
        bench.Model.Answers.Enqueue("SELECT c.ean FROM catalog c");
        Assert.Null((await bench.Questions.AskAsync(bench.Workspace, "all products")).Problem);

        // The app is closed and opened again.
        var again = new LicenseService(new SignedLicenses(Bench.Signing.PublicKey), new LicenseFile(bench.Folders), () => bench.Today);
        Assert.Equal("Acme Ltd", again.Current?.Holder);
    }

    [Fact]
    public void A_license_still_needs_the_key_of_the_model()
    {
        using var bench = new Bench();
        bench.Model.Ready = false;
        bench.Questions.Activate(Key("Acme Ltd"));

        Assert.NotNull(bench.Questions.License);
        Assert.False(bench.Questions.CanAsk);
    }

    [Fact]
    public void A_key_that_was_changed_or_signed_by_someone_else_is_refused()
    {
        using var bench = new Bench();
        var genuine = Key("Acme Ltd", new DateOnly(2026, 12, 31));
        var other = SignedLicenses.Issue(new License("Acme Ltd", null), SignedLicenses.NewSigningKey().PrivatePem);
        var longer = SignedLicenses.Issue(new License("Acme Ltd", null), Bench.Signing.PrivatePem).Split('.')[0] + "." + genuine.Split('.')[1];

        foreach (var key in new[] { other, longer, genuine[..^3] + "AAA", "SSQL-abc", "hello", "SSQL-.", "" + genuine.Replace("SSQL-", "") })
            Assert.Throws<DomainException>(() => bench.Questions.Activate(key));
        Assert.Null(bench.Questions.License);
        Assert.Null(new LicenseFile(bench.Folders).Load());
    }

    [Fact]
    public void A_license_holds_through_its_last_day_and_not_after()
    {
        using var bench = new Bench();
        bench.Questions.Activate(Key("Acme Ltd", new DateOnly(2026, 12, 31)));

        bench.Today = new DateOnly(2026, 12, 31);
        Assert.True(bench.Questions.CanAsk);
        bench.Today = new DateOnly(2027, 1, 1);
        Assert.False(bench.Questions.CanAsk);
        Assert.Equal("The license of Acme Ltd ran out on 31 December 2026.", bench.Questions.LicenseProblem);
        Assert.Contains("ran out", Assert.Throws<DomainException>(() => bench.Questions.Activate(Key("Acme Ltd", new DateOnly(2026, 12, 31)))).Message);
    }

    [Fact]
    public void The_released_app_holds_a_real_public_key()
    {
        var (privatePem, _) = SignedLicenses.NewSigningKey();
        // A key from any other signer is refused by the release key, and the release key itself parses.
        Assert.Null(new SignedLicenses(SignedLicenses.ReleasePublicKey).Read(SignedLicenses.Issue(new License("x", null), privatePem)));
        Assert.Equal(91, Convert.FromBase64String(SignedLicenses.ReleasePublicKey).Length);
    }
}
