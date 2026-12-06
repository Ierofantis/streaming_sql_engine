using System.Globalization;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Licensing;
using StreamingSql.Infrastructure.Licensing;

// The maker's tool: makes the signing key once, then a license key for each customer.
// The private key stays on the maker's computer; it is never part of the app or the repository.

var keyPath = Option("--key") ?? Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), ".streaming-sql", "license-signing-key.pem");

try
{
    switch (args.FirstOrDefault())
    {
        case "new-key":
            if (File.Exists(keyPath)) return Fail($"There is already a signing key at {keyPath}. Licenses issued with it stop working if you replace it, so it is left alone.");
            var (privatePem, publicKey) = SignedLicenses.NewSigningKey();
            Directory.CreateDirectory(Path.GetDirectoryName(keyPath)!);
            File.WriteAllText(keyPath, privatePem);
            Console.WriteLine($"Signing key written to {keyPath}. Keep it private and keep a backup.");
            Console.WriteLine("Public key, for SignedLicenses.ReleasePublicKey:");
            Console.WriteLine(publicKey);
            return 0;

        case "public-key":
            Console.WriteLine(SignedLicenses.PublicKeyOf(File.ReadAllText(keyPath)));
            return 0;

        case "issue":
            var holder = args.Skip(1).FirstOrDefault(arg => !arg.StartsWith("--"));
            if (holder is null || holder == Option("--days") || holder == Option("--until") || holder == Option("--key"))
                return Fail("Say who the license is for: issue \"Name or company\" [--days 365 | --until 2027-12-31]");
            DateOnly? expires = null;
            if (Option("--until") is { } until) expires = DateOnly.ParseExact(until, "yyyy-MM-dd", CultureInfo.InvariantCulture);
            else if (Option("--days") is { } days) expires = DateOnly.FromDateTime(DateTime.Today).AddDays(int.Parse(days, CultureInfo.InvariantCulture));
            if (!File.Exists(keyPath)) return Fail($"There is no signing key at {keyPath}. Run new-key first.");
            var license = new License(holder, expires);
            var key = SignedLicenses.Issue(license, File.ReadAllText(keyPath));
            if (new SignedLicenses(SignedLicenses.ReleasePublicKey).Read(key) is null)
                Console.Error.WriteLine("Warning: the released app will refuse this key, because it was built with a different public key.");
            Console.Error.WriteLine(license.Describe());
            Console.WriteLine(key);
            return 0;

        default:
            Console.WriteLine("""
                license-tool new-key                      make the signing key (once)
                license-tool public-key                   show the public key the app must hold
                license-tool issue "Holder" [--days N | --until yyyy-MM-dd]
                                                          make a license key for a customer
                Add --key <path> to use a signing key somewhere else.
                """);
            return args.Length == 0 ? 0 : 1;
    }
}
catch (Exception problem) when (problem is DomainException or FormatException or IOException or UnauthorizedAccessException)
{
    return Fail(problem.Message);
}

string? Option(string name)
{
    var at = Array.IndexOf(args, name);
    return at >= 0 && at + 1 < args.Length ? args[at + 1] : null;
}

static int Fail(string message)
{
    Console.Error.WriteLine(message);
    return 1;
}
