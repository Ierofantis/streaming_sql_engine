using System.Globalization;
using StreamingSql.Domain.Common;
using StreamingSql.Domain.Licensing;

namespace StreamingSql.Application;

/// <summary>Tells a genuine license key from any other text.</summary>
public interface ILicenseVerifier
{
    /// <summary>The license a key stands for, or null when the key was not issued by the maker of the app.</summary>
    License? Read(string key);
}

/// <summary>Where the key the person activated is kept on this computer.</summary>
public interface ILicenseStore
{
    string? Load();
    void Save(string key);
}

/// <summary>The license this copy of the app runs under, if any.</summary>
public sealed class LicenseService
{
    private readonly ILicenseVerifier _verifier;
    private readonly ILicenseStore _store;
    private readonly Func<DateOnly> _today;
    private License? _license;

    public LicenseService(ILicenseVerifier verifier, ILicenseStore store, Func<DateOnly>? today = null)
    {
        _verifier = verifier;
        _store = store;
        _today = today ?? (() => DateOnly.FromDateTime(DateTime.Today));
        try
        {
            if (store.Load() is { } key) _license = verifier.Read(key);
        }
        catch (Exception problem) when (problem is IOException or UnauthorizedAccessException)
        {
            // A license file that cannot be read is no license; the person can activate again.
        }
    }

    /// <summary>The license in force today, or null.</summary>
    public License? Current => _license is { } license && license.HoldsOn(_today()) ? license : null;

    /// <summary>Why there is no license in force, in words for the person; null when there is one.</summary>
    public string? Problem => _license switch
    {
        null => "Asking in plain language is part of the licensed edition.",
        { } license when !license.HoldsOn(_today()) =>
            $"The license of {license.Holder} ran out on {license.Expires!.Value.ToString("d MMMM yyyy", CultureInfo.InvariantCulture)}.",
        _ => null,
    };

    /// <summary>Takes a key the person pasted. A key that is not genuine or has run out is refused and changes nothing.</summary>
    public License Activate(string key)
    {
        if (string.IsNullOrWhiteSpace(key)) throw new DomainException("Paste your license key first.");
        var license = _verifier.Read(key.Trim())
            ?? throw new DomainException("This is not a license key for this app. Copy it again, whole, from the message you received.");
        if (!license.HoldsOn(_today()))
            throw new DomainException($"This license ran out on {license.Expires!.Value.ToString("d MMMM yyyy", CultureInfo.InvariantCulture)}.");
        _store.Save(key.Trim());
        _license = license;
        return license;
    }
}
