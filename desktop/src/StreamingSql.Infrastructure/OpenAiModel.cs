using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using StreamingSql.Application;

namespace StreamingSql.Infrastructure;

/// <summary>
/// OpenAI's chat API. The key comes from the OPENAI_API_KEY environment variable,
/// from a .env file next to the app, or from the key the person saved in the app,
/// which is kept encrypted for their Windows account only.
/// </summary>
[System.Runtime.Versioning.SupportedOSPlatform("windows")]
public sealed class OpenAiModel : ILanguageModel
{
    private const string Url = "https://api.openai.com/v1/chat/completions";
    private const string DefaultModel = "gpt-5.4-mini";

    private readonly HttpClient _http = new() { Timeout = TimeSpan.FromSeconds(60) };
    private readonly string _keyFile;
    private string? _key;

    public OpenAiModel(AppFolders folders)
    {
        _keyFile = Path.Combine(folders.Home, "openai.key");
        var env = DotEnv();
        _key = NotEmpty(Environment.GetEnvironmentVariable("OPENAI_API_KEY")) ?? NotEmpty(env.GetValueOrDefault("OPENAI_API_KEY")) ?? Saved();
        Model = NotEmpty(Environment.GetEnvironmentVariable("OPENAI_MODEL")) ?? NotEmpty(env.GetValueOrDefault("OPENAI_MODEL")) ?? DefaultModel;
    }

    public bool Ready => _key is not null;

    public string Model { get; }

    public void UseKey(string key)
    {
        _key = key;
        Directory.CreateDirectory(Path.GetDirectoryName(_keyFile)!);
        File.WriteAllBytes(_keyFile, ProtectedData.Protect(Encoding.UTF8.GetBytes(key), null, DataProtectionScope.CurrentUser));
    }

    public async Task<string> CompleteAsync(IReadOnlyList<ChatMessage> messages, CancellationToken cancel)
    {
        if (_key is null) throw new AskException("Asking in words needs an OpenAI key.");
        var body = JsonSerializer.Serialize(new
        {
            model = Model,
            messages = messages.Select(message => new { role = message.Role, content = message.Content }),
        });
        using var request = new HttpRequestMessage(HttpMethod.Post, Url) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _key);

        HttpResponseMessage response;
        string text;
        try
        {
            response = await _http.SendAsync(request, cancel);
            text = await response.Content.ReadAsStringAsync(cancel);
        }
        catch (TaskCanceledException) when (!cancel.IsCancellationRequested)
        {
            throw new AskException("OpenAI took too long to answer. Try again.");
        }
        catch (HttpRequestException problem)
        {
            throw new AskException($"Could not reach OpenAI: {problem.Message}");
        }

        using (response)
        {
            if (!response.IsSuccessStatusCode)
            {
                var detail = Detail(text);
                throw new AskException(response.StatusCode switch
                {
                    HttpStatusCode.Unauthorized => "OpenAI refused the key. Check that it is correct.",
                    HttpStatusCode.TooManyRequests => $"OpenAI is rate-limiting or the account is out of credit. {detail}".Trim(),
                    _ => $"OpenAI answered with an error ({(int)response.StatusCode}). {detail}".Trim(),
                });
            }
            try
            {
                using var json = JsonDocument.Parse(text);
                return json.RootElement.GetProperty("choices")[0].GetProperty("message").GetProperty("content").GetString() ?? "";
            }
            catch (Exception problem) when (problem is JsonException or KeyNotFoundException or InvalidOperationException or IndexOutOfRangeException)
            {
                throw new AskException("OpenAI returned an answer in an unexpected form.");
            }
        }
    }

    private static string Detail(string text)
    {
        try
        {
            using var json = JsonDocument.Parse(text);
            return json.RootElement.GetProperty("error").GetProperty("message").GetString() ?? "";
        }
        catch (Exception)
        {
            return "";
        }
    }

    private string? Saved()
    {
        try
        {
            return File.Exists(_keyFile)
                ? NotEmpty(Encoding.UTF8.GetString(ProtectedData.Unprotect(File.ReadAllBytes(_keyFile), null, DataProtectionScope.CurrentUser)))
                : null;
        }
        catch (Exception problem) when (problem is CryptographicException or IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>KEY=value lines of a .env file in the folder the app was started from or next to the app.</summary>
    private static Dictionary<string, string> DotEnv()
    {
        var values = new Dictionary<string, string>();
        foreach (var folder in new[] { Environment.CurrentDirectory, AppContext.BaseDirectory })
        {
            var file = Path.Combine(folder, ".env");
            if (!File.Exists(file)) continue;
            foreach (var raw in File.ReadLines(file))
            {
                var line = raw.Trim();
                var split = line.IndexOf('=');
                if (line.Length == 0 || line[0] == '#' || split < 1) continue;
                values.TryAdd(line[..split].Trim(), line[(split + 1)..].Trim().Trim('"', '\''));
            }
        }
        return values;
    }

    private static string? NotEmpty(string? text) => string.IsNullOrWhiteSpace(text) ? null : text.Trim();
}
