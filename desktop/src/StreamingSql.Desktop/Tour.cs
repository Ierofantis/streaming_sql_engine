using System.Windows;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using System.Windows.Threading;
using StreamingSql.Desktop.ViewModels;

namespace StreamingSql.Desktop;

/// <summary>
/// Started with "--tour folder", the app walks itself through the three steps
/// with sample files and saves a picture of each screen: a quick check that the
/// whole thing works from end to end, and the pictures for the README.
/// </summary>
public static class Tour
{
    public static async Task RunAsync(MainWindow window, ShellViewModel shell, string folder)
    {
        var notes = new List<string>();
        try
        {
            Directory.CreateDirectory(folder);
            await Settle();
            Shot(window, folder, "1-files-empty");

            await shell.Files.CreateSamplesAsync(int.TryParse(Environment.GetEnvironmentVariable("TOUR_ROWS"), out var rows) ? rows : 200_000, 4);
            await Settle();
            Shot(window, folder, "2-files");
            notes.Add($"files: {string.Join(", ", shell.Files.Items.Select(item => $"{item.Name} ({item.Detail})"))}");

            shell.Go(2);
            shell.Question.ShowButtons();
            window.Height = 1180;
            await Settle();
            Shot(window, folder, "3-question");
            notes.Add($"question: {shell.Question.SqlNote}\n{shell.Question.Sql}");

            shell.Question.Kinds[2].Click.Execute(null);
            shell.Question.Mains[1].Click.Execute(null);
            shell.Question.MissingFrom[1].Click.Execute(null);
            shell.Question.AddCondition.Execute(null);
            shell.Question.Conditions[0].Subject = shell.Question.Conditions[0].Columns.First(option => option.Label == "feed · title");
            shell.Question.Conditions[0].Test = ConditionRow.Tests.First(test => test.Label == "contains");
            shell.Question.Conditions[0].Value = "a";
            await Settle();
            Shot(window, folder, "4-question-missing");
            Scroll(window, 420);
            await Settle();
            Shot(window, folder, "4-question-search");
            Scroll(window, 0);
            notes.Add($"missing: {shell.Question.SqlNote}\n{shell.Question.Sql}");

            shell.Question.Conditions[0].Remove.Execute(null);
            shell.Question.Mains[0].Click.Execute(null);
            shell.Question.Kinds[0].Click.Execute(null);
            shell.Question.Ideas.First(idea => idea.Label.StartsWith("catalog's stock") && idea.Label.Contains("on_hand")).Click.Execute(null);
            window.Height = 860;
            await Settle();
            shell.Run(shell.Question.Sql);
            await Settle();
            while (shell.Result.IsRunning) await Task.Delay(50);
            await Settle();
            Shot(window, folder, "5-result");
            notes.Add($"result: {shell.Result.Status} · {shell.Result.Rate} rows/s · {shell.Result.Memory} MB · {shell.Result.TimeSub} · banner: {shell.Banner}");

            shell.Result.Tabs[2].Click.Execute(null);
            await Settle();
            Shot(window, folder, "6-python");

            shell.ToggleGuide.Execute(null);
            await Settle();
            Shot(window, folder, "7-guide");

            shell.Go(2);
            if (QuestionViewModel.AskInWordsOffered) shell.Question.Panes[0].Click.Execute(null);
            await Settle();
            Shot(window, folder, "8-question-again");
            notes.Add($"can ask: {shell.Question.CanAsk} · licensed: {shell.Question.IsLicensed} · {shell.Question.AskNote}");
        }
        catch (Exception problem)
        {
            notes.Add($"FAILED: {problem}");
        }
        File.WriteAllLines(Path.Combine(folder, "tour.txt"), notes);
        System.Windows.Application.Current.Shutdown();
    }

    /// <summary>Scrolls the page that is on screen, to show what a small screen cuts off.</summary>
    private static void Scroll(DependencyObject from, double offset)
    {
        for (var at = 0; at < VisualTreeHelper.GetChildrenCount(from); at++)
        {
            var child = VisualTreeHelper.GetChild(from, at);
            if (child is System.Windows.Controls.ScrollViewer { IsVisible: true, ScrollableHeight: > 100 } page) page.ScrollToVerticalOffset(offset);
            else Scroll(child, offset);
        }
    }

    private static async Task Settle()
    {
        await Task.Delay(250);
        await Dispatcher.CurrentDispatcher.InvokeAsync(() => { }, DispatcherPriority.ApplicationIdle);
    }

    private static void Shot(Window window, string folder, string name)
    {
        var root = (FrameworkElement)window.Content;
        var picture = new RenderTargetBitmap((int)root.ActualWidth, (int)root.ActualHeight, 96, 96, PixelFormats.Pbgra32);
        picture.Render(root);
        var encoder = new PngBitmapEncoder();
        encoder.Frames.Add(BitmapFrame.Create(picture));
        using var file = File.Create(Path.Combine(folder, name + ".png"));
        encoder.Save(file);
    }
}
