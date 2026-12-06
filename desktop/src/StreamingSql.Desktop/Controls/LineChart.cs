using System.Globalization;
using System.Windows;
using System.Windows.Input;
using System.Windows.Media;

namespace StreamingSql.Desktop.Controls;

/// <summary>
/// One measure over the seconds of a run: a line on a zero-based axis, with a
/// reading under the pointer. Drawn directly, so it stays cheap while it updates
/// several times a second.
/// </summary>
public sealed class LineChart : FrameworkElement
{
    public static readonly DependencyProperty PointsProperty = DependencyProperty.Register(
        nameof(Points), typeof(IReadOnlyList<Point>), typeof(LineChart),
        new FrameworkPropertyMetadata(null, FrameworkPropertyMetadataOptions.AffectsRender));

    public static readonly DependencyProperty StrokeProperty = DependencyProperty.Register(
        nameof(Stroke), typeof(Brush), typeof(LineChart),
        new FrameworkPropertyMetadata(Brushes.White, FrameworkPropertyMetadataOptions.AffectsRender));

    public static readonly DependencyProperty UnitProperty = DependencyProperty.Register(
        nameof(Unit), typeof(string), typeof(LineChart), new FrameworkPropertyMetadata("", FrameworkPropertyMetadataOptions.AffectsRender));

    private static readonly CultureInfo English = CultureInfo.GetCultureInfo("en-US");
    private static readonly Typeface Face = new("Segoe UI");
    private const double Left = 56, Right = 12, Top = 10, Bottom = 22;

    private Point? _pointer;

    /// <summary>X is seconds into the run, Y the measure.</summary>
    public IReadOnlyList<Point>? Points { get => (IReadOnlyList<Point>?)GetValue(PointsProperty); set => SetValue(PointsProperty, value); }
    public Brush Stroke { get => (Brush)GetValue(StrokeProperty); set => SetValue(StrokeProperty, value); }
    public string Unit { get => (string)GetValue(UnitProperty); set => SetValue(UnitProperty, value); }

    private Brush Faint => (Brush)FindResource("Faint");
    private Brush Line => (Brush)FindResource("Line");
    private Brush Ink => (Brush)FindResource("Text");
    private Brush Raised => (Brush)FindResource("Raised");
    private Brush LineStrong => (Brush)FindResource("LineStrong");
    private Brush Surface => (Brush)FindResource("Panel");

    protected override void OnMouseMove(MouseEventArgs e)
    {
        _pointer = e.GetPosition(this);
        InvalidateVisual();
    }

    protected override void OnMouseLeave(MouseEventArgs e)
    {
        _pointer = null;
        InvalidateVisual();
    }

    protected override void OnRender(DrawingContext dc)
    {
        var width = ActualWidth - Left - Right;
        var height = ActualHeight - Top - Bottom;
        dc.DrawRectangle(Brushes.Transparent, null, new Rect(0, 0, ActualWidth, ActualHeight));   // so the pointer is seen everywhere
        if (width <= 10 || height <= 10) return;

        var points = Points;
        if (points is null || points.Count == 0)
        {
            var none = Label("Nothing measured yet", Faint, 12);
            dc.DrawText(none, new Point(Left + (width - none.Width) / 2, Top + (height - none.Height) / 2));
            return;
        }

        var top = Nice(points.Max(point => point.Y));
        var end = Math.Max(points[^1].X, 0.2);
        double X(double seconds) => Left + seconds / end * width;
        double Y(double value) => Top + height - value / top * height;

        var grid = new Pen(Line, 1);
        grid.Freeze();
        foreach (var share in new[] { 0.0, 0.5, 1.0 })
        {
            var y = Math.Round(Y(top * share)) + 0.5;
            dc.DrawLine(grid, new Point(Left, y), new Point(Left + width, y));
            var text = Label(Number(top * share), Faint, 11);
            dc.DrawText(text, new Point(Left - 8 - text.Width, y - text.Height / 2));
        }
        dc.DrawText(Label("0 s", Faint, 11), new Point(Left, Top + height + 5));
        var last = Label($"{end.ToString(end < 10 ? "0.0" : "0", English)} s", Faint, 11);
        dc.DrawText(last, new Point(Left + width - last.Width, Top + height + 5));

        var line = new StreamGeometry();
        var area = new StreamGeometry();
        using (var draw = line.Open())
        using (var fill = area.Open())
        {
            draw.BeginFigure(new Point(X(points[0].X), Y(points[0].Y)), false, false);
            fill.BeginFigure(new Point(X(points[0].X), Y(0)), true, true);
            fill.LineTo(new Point(X(points[0].X), Y(points[0].Y)), false, false);
            foreach (var point in points.Skip(1))
            {
                draw.LineTo(new Point(X(point.X), Y(point.Y)), true, true);
                fill.LineTo(new Point(X(point.X), Y(point.Y)), false, false);
            }
            fill.LineTo(new Point(X(points[^1].X), Y(0)), false, false);
        }
        line.Freeze();
        area.Freeze();
        var wash = Stroke.Clone();
        wash.Opacity = 0.14;
        wash.Freeze();
        dc.DrawGeometry(wash, null, area);
        var pen = new Pen(Stroke, 2) { LineJoin = PenLineJoin.Round, StartLineCap = PenLineCap.Round, EndLineCap = PenLineCap.Round };
        pen.Freeze();
        dc.DrawGeometry(null, pen, line);

        // The reading: the measurement nearest the pointer, or the latest one.
        var at = points[^1];
        var hovering = _pointer is { } pointer && pointer.X >= Left - 4 && pointer.X <= Left + width + 4;
        if (hovering) at = points.MinBy(point => Math.Abs(X(point.X) - _pointer!.Value.X));
        var spot = new Point(X(at.X), Y(at.Y));
        if (hovering)
        {
            var cross = new Pen(LineStrong, 1);
            cross.Freeze();
            dc.DrawLine(cross, new Point(Math.Round(spot.X) + 0.5, Top), new Point(Math.Round(spot.X) + 0.5, Top + height));
        }
        dc.DrawEllipse(Stroke, new Pen(Surface, 2), spot, 4, 4);
        if (!hovering) return;

        var reading = Label($"{Number(at.Y)} {Unit}", Ink, 12);
        var when = Label($"at {at.X.ToString("0.0", English)} s", Faint, 11);
        var box = new Size(Math.Max(reading.Width, when.Width) + 20, reading.Height + when.Height + 14);
        var x = spot.X + 12 + box.Width > ActualWidth ? spot.X - 12 - box.Width : spot.X + 12;
        var y0 = Math.Clamp(spot.Y - box.Height / 2, 2, Math.Max(2, ActualHeight - box.Height - 2));
        dc.DrawRoundedRectangle(Raised, new Pen(LineStrong, 1), new Rect(new Point(x, y0), box), 4, 4);
        dc.DrawText(reading, new Point(x + 10, y0 + 6));
        dc.DrawText(when, new Point(x + 10, y0 + 7 + reading.Height));
    }

    private FormattedText Label(string text, Brush brush, double size) =>
        new(text, English, FlowDirection.LeftToRight, Face, size, brush, VisualTreeHelper.GetDpi(this).PixelsPerDip);

    private static string Number(double value) => value switch
    {
        >= 1_000_000 => (value / 1_000_000).ToString("0.#", English) + "M",
        >= 10_000 => (value / 1000).ToString("0", English) + "k",
        >= 100 => value.ToString("N0", English),
        _ => value.ToString("0.#", English),
    };

    /// <summary>The next round number at or above the value, for the top of the axis.</summary>
    private static double Nice(double value)
    {
        if (value <= 0) return 1;
        var power = Math.Pow(10, Math.Floor(Math.Log10(value)));
        foreach (var step in new[] { 1.0, 2.0, 2.5, 5.0, 10.0 })
            if (value <= step * power) return step * power;
        return 10 * power;
    }
}
