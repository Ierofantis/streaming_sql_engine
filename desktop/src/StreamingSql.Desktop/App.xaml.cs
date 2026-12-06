using System.Windows;
using StreamingSql.Application;
using StreamingSql.Desktop.ViewModels;
using StreamingSql.Infrastructure;
using StreamingSql.Infrastructure.Engine;
using StreamingSql.Infrastructure.Files;
using StreamingSql.Infrastructure.Licensing;

namespace StreamingSql.Desktop;

/// <summary>Where the layers are put together: infrastructure behind the use cases, the use cases behind the screens.</summary>
public partial class App : System.Windows.Application
{
    protected override void OnStartup(StartupEventArgs e)
    {
        base.OnStartup(e);

        var folders = new AppFolders();
        var workspaces = new WorkspaceService(new FileInspector(new ExcelSheets(folders)), new SampleFiles(folders));
        var licenses = new LicenseService(new SignedLicenses(SignedLicenses.ReleasePublicKey), new LicenseFile(folders));
        var questions = new QuestionService(new OpenAiModel(folders), licenses);
        var runs = new RunService(new PreferredQueryEngine(), new ResultFiles(folders), new ProcessMemory());

        var shell = new ShellViewModel(workspaces, questions, runs);
        var window = new MainWindow { DataContext = shell };
        DispatcherUnhandledException += (_, problem) =>
        {
            shell.Fail($"Something went wrong: {problem.Exception.Message}");
            problem.Handled = true;
        };
        window.Show();

        var tour = Array.IndexOf(e.Args, "--tour");
        if (tour >= 0 && tour + 1 < e.Args.Length) _ = Tour.RunAsync(window, shell, e.Args[tour + 1]);
    }
}
