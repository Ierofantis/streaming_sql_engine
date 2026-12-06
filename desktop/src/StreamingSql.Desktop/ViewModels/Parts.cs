using System.Collections.ObjectModel;
using System.Globalization;
using System.Windows.Input;

namespace StreamingSql.Desktop.ViewModels;

/// <summary>One of several things to choose from, shown as a button that is on or off.</summary>
public sealed class Pick : Observable
{
    private string _label = "";
    private bool _isOn;
    private Action _click = () => { };

    public string Label { get => _label; private set => Set(ref _label, value); }
    public bool IsOn { get => _isOn; private set => Set(ref _isOn, value); }
    /// <summary>A number in front of the label, for the steps.</summary>
    public string? Badge { get; init; }
    public ICommand Click { get; }

    public Pick() => Click = new Command(() => _click());

    /// <summary>Brings a list of buttons up to date without replacing the buttons, so focus stays where it is.</summary>
    public static void Sync(ObservableCollection<Pick> picks, IEnumerable<(string Label, bool IsOn, Action Click)> wanted)
    {
        var list = wanted.ToList();
        while (picks.Count > list.Count) picks.RemoveAt(picks.Count - 1);
        for (var at = 0; at < list.Count; at++)
        {
            if (at == picks.Count) picks.Add(new Pick { Badge = null });
            picks[at].Label = list[at].Label;
            picks[at].IsOn = list[at].IsOn;
            picks[at]._click = list[at].Click;
        }
    }

    public static Pick Step(int number, string label, Action click) =>
        new() { Badge = number.ToString(), _label = label, _click = click };

    public void Turn(bool on) => IsOn = on;
}

/// <summary>An entry of a drop-down list.</summary>
public sealed record Choice<T>(T Value, string Label)
{
    public override string ToString() => Label;
}

public static class Fmt
{
    private static readonly CultureInfo English = CultureInfo.GetCultureInfo("en-US");

    public static string Count(long number) => number.ToString("N0", English);

    public static string Count(double number) => Math.Round(number).ToString("N0", English);

    public static string Size(long bytes) => bytes switch
    {
        < 1024 => $"{bytes} bytes",
        < 1024 * 1024 => $"{(bytes / 1024.0).ToString("0.#", English)} KB",
        < 1024L * 1024 * 1024 => $"{(bytes / (1024.0 * 1024)).ToString("0.#", English)} MB",
        _ => $"{(bytes / (1024.0 * 1024 * 1024)).ToString("0.##", English)} GB",
    };

    public static string Seconds(TimeSpan time) => time.TotalSeconds switch
    {
        < 10 => time.TotalSeconds.ToString("0.0", English),
        < 100 => time.TotalSeconds.ToString("0", English),
        _ => $"{(int)time.TotalMinutes}:{time.Seconds:00}",
    };

    public static string SecondsUnit(TimeSpan time) => time.TotalSeconds < 100 ? "s" : "min";

    public static string Duration(TimeSpan time) => $"{Seconds(time)} {SecondsUnit(time)}";

    public static string Mb(double megabytes) => megabytes.ToString(megabytes < 10 ? "0.0" : "N0", English);

    public static string Plural(long count, string one, string many) => $"{Count(count)} {(count == 1 ? one : many)}";
}
