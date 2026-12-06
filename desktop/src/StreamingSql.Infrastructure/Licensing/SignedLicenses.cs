using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using StreamingSql.Application;
using StreamingSql.Domain.Licensing;

namespace StreamingSql.Infrastructure.Licensing;

/// <summary>
/// License keys signed by the maker of the app. A key is the license's text and
/// a signature over it; the app holds only the public half of the signing key,
/// so it can check a key but nobody can make one from the app.
/// Form: SSQL-{text}.{signature}, both base64url. Text: "1", holder, last day or empty, one per line.
/// </summary>
public sealed class SignedLicenses(string publicKey) : ILicenseVerifier
{
    private const string Prefix = "SSQL-";

    /// <summary>The public half of the key that signs the licenses of the released app.</summary>
    public const string ReleasePublicKey = "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE8IrhEVBPmGcIThwr368Sh0xwfrPoUA3v8inYvRJYEJCPeR4Vm72FieYVKzwCFNtO2nhIXfiiMbUps4+4nxYKAw==";

    public License? Read(string key)
    {
        try
        {
            key = string.Concat(key.Where(c => !char.IsWhiteSpace(c)));
            if (!key.StartsWith(Prefix, StringComparison.Ordinal)) return null;
            var parts = key[Prefix.Length..].Split('.');
            if (parts.Length != 2) return null;
            var text = Decode(parts[0]);
            using var signer = ECDsa.Create();
            signer.ImportSubjectPublicKeyInfo(Convert.FromBase64String(publicKey), out _);
            if (!signer.VerifyData(text, Decode(parts[1]), HashAlgorithmName.SHA256)) return null;

            var lines = Encoding.UTF8.GetString(text).Split('\n');
            if (lines.Length != 3 || lines[0] != "1") return null;
            DateOnly? expires = lines[2].Length == 0 ? null : DateOnly.ParseExact(lines[2], "yyyy-MM-dd", CultureInfo.InvariantCulture);
            return new License(lines[1], expires);
        }
        catch (Exception problem) when (problem is FormatException or CryptographicException or Domain.Common.DomainException)
        {
            return null;
        }
    }

    /// <summary>Makes the key for a license. Needs the private half of the signing key, which never ships with the app.</summary>
    public static string Issue(License license, string privateKeyPem)
    {
        using var signer = ECDsa.Create();
        signer.ImportFromPem(privateKeyPem);
        var text = Encoding.UTF8.GetBytes($"1\n{license.Holder}\n{license.Expires?.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}");
        return $"{Prefix}{Encode(text)}.{Encode(signer.SignData(text, HashAlgorithmName.SHA256))}";
    }

    /// <summary>A new signing key: the private half as PEM, the public half as the app holds it.</summary>
    public static (string PrivatePem, string PublicKey) NewSigningKey()
    {
        using var signer = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        return (signer.ExportPkcs8PrivateKeyPem(), Convert.ToBase64String(signer.ExportSubjectPublicKeyInfo()));
    }

    /// <summary>The public half that belongs to a private key.</summary>
    public static string PublicKeyOf(string privateKeyPem)
    {
        using var signer = ECDsa.Create();
        signer.ImportFromPem(privateKeyPem);
        return Convert.ToBase64String(signer.ExportSubjectPublicKeyInfo());
    }

    private static string Encode(byte[] bytes) => Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static byte[] Decode(string text)
    {
        text = text.Replace('-', '+').Replace('_', '/');
        return Convert.FromBase64String(text.PadRight(text.Length + (4 - text.Length % 4) % 4, '='));
    }
}

/// <summary>The activated key, in a file in the app's own folder.</summary>
public sealed class LicenseFile(AppFolders folders) : ILicenseStore
{
    private string Path => System.IO.Path.Combine(folders.Home, "license.key");

    public string? Load() => File.Exists(Path) ? File.ReadAllText(Path) : null;

    public void Save(string key)
    {
        Directory.CreateDirectory(folders.Home);
        File.WriteAllText(Path, key);
    }
}
