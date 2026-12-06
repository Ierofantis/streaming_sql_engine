namespace StreamingSql.Infrastructure;

/// <summary>The app's own folders on this computer. Nothing is written anywhere else.</summary>
public sealed class AppFolders
{
    public string Home { get; }

    public AppFolders(string? home = null)
    {
        Home = home
            ?? Environment.GetEnvironmentVariable("STREAMING_SQL_HOME")
            ?? Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "StreamingSql");
    }

    public string Samples => Folder("samples");
    public string Converted => Folder("converted");
    public string Results => Folder("results");

    private string Folder(string name)
    {
        var path = Path.Combine(Home, name);
        Directory.CreateDirectory(path);
        return path;
    }
}
