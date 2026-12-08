using System.Text;
using StreamingSql.Domain.Files;

namespace StreamingSql.Application;

/// <summary>The same question as a short script for the streaming-sql-engine Python library.</summary>
public static class PythonScript
{
    /// <param name="home">The user's own folder. Files inside it are written as <c>~\...</c>, so that a script
    /// someone shares does not carry their Windows user name. Null takes this computer's.</param>
    public static string For(Workspace workspace, string sql, string? home = null)
    {
        home = (home ?? Environment.GetFolderPath(Environment.SpecialFolder.UserProfile)).TrimEnd('\\', '/');
        var paths = workspace.Files.Select(file => PathCode(file.Location.Path, home)).ToList();
        var script = new StringBuilder();
        if (paths.Any(path => path.StartsWith("os.", StringComparison.Ordinal)))
        {
            script.AppendLine("import os");
            script.AppendLine();
        }
        script.AppendLine("from streaming_sql_engine import Engine");
        script.AppendLine();
        script.AppendLine("engine = Engine()");
        foreach (var (file, path) in workspace.Files.Zip(paths))
        {
            var sheet = file.IsWorkbook && file.Location.Sheet is { } name ? $", sheet=\"{name.Replace("\\", "\\\\").Replace("\"", "\\\"")}\"" : "";
            script.AppendLine($"engine.register_file(\"{file.Name}\", {path}{sheet})");
        }
        script.AppendLine();
        script.AppendLine("sql = \"\"\"");
        script.AppendLine(sql.Trim());
        script.AppendLine("\"\"\"");
        script.AppendLine();
        script.AppendLine("for row in engine.query(sql):");
        script.Append("    print(row)");
        return script.ToString();
    }

    private static string PathCode(string path, string home) =>
        home.Length > 0 && path.Length > home.Length + 1 && path[home.Length] is '\\' or '/'
            && path.StartsWith(home, StringComparison.OrdinalIgnoreCase)
            ? $"os.path.expanduser(r\"~{path[home.Length..]}\")"
            : $"r\"{path}\"";
}
