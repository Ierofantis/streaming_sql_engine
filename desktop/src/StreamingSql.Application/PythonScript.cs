using System.Text;
using StreamingSql.Domain.Files;

namespace StreamingSql.Application;

/// <summary>The same question as a short script for the streaming-sql-engine Python library.</summary>
public static class PythonScript
{
    public static string For(Workspace workspace, string sql)
    {
        var script = new StringBuilder();
        script.AppendLine("from streaming_sql_engine import Engine");
        script.AppendLine();
        script.AppendLine("engine = Engine()");
        foreach (var file in workspace.Files)
        {
            var sheet = file.IsWorkbook && file.Location.Sheet is { } name ? $", sheet=\"{name.Replace("\\", "\\\\").Replace("\"", "\\\"")}\"" : "";
            script.AppendLine($"engine.register_file(\"{file.Name}\", r\"{file.Location.Path}\"{sheet})");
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
}
