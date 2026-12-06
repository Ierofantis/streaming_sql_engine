using System.Runtime.InteropServices;
using System.Windows;
using System.Windows.Interop;
using StreamingSql.Desktop.ViewModels;

namespace StreamingSql.Desktop;

public partial class MainWindow : Window
{
    public MainWindow()
    {
        InitializeComponent();
        // Never larger than the screen: on a small or heavily scaled display the title bar would start above its top edge.
        Width = Math.Min(Width, SystemParameters.WorkArea.Width);
        Height = Math.Min(Height, SystemParameters.WorkArea.Height);
        SourceInitialized += (_, _) =>
        {
            // A dark title bar, to go with the rest of the window.
            var dark = 1;
            _ = DwmSetWindowAttribute(new WindowInteropHelper(this).Handle, 20, ref dark, sizeof(int));
        };
    }

    /// <summary>Files dropped anywhere on the window are added to the list.</summary>
    private void OnDrop(object sender, DragEventArgs e)
    {
        if (DataContext is not ShellViewModel shell || e.Data.GetData(DataFormats.FileDrop) is not string[] paths) return;
        shell.Go(1);
        _ = shell.Files.AddAsync(paths);
    }

    [DllImport("dwmapi.dll")]
    private static extern int DwmSetWindowAttribute(IntPtr window, int attribute, ref int value, int size);
}
