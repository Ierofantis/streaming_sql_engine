using System.Windows;
using System.Windows.Controls;
using StreamingSql.Desktop.ViewModels;

namespace StreamingSql.Desktop.Views;

public partial class QuestionView : UserControl
{
    public QuestionView() => InitializeComponent();

    // A password box does not bind its text, on purpose; hand it over by hand.
    private void OnKeyChanged(object sender, RoutedEventArgs e)
    {
        if (DataContext is QuestionViewModel question) question.KeyText = KeyBox.Password;
    }

    private void OnKeySaved(object sender, RoutedEventArgs e) => KeyBox.Clear();

    private void OnPickWithButtons(object sender, RoutedEventArgs e) => (DataContext as QuestionViewModel)?.ShowButtons();
}
