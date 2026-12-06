using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;

namespace StreamingSql.Desktop.Controls;

/// <summary>A read-only table of text rows whose columns are named at run time.</summary>
public sealed class RowsGrid : DataGrid
{
    public static readonly DependencyProperty ColumnNamesProperty = DependencyProperty.Register(
        nameof(ColumnNames), typeof(IReadOnlyList<string>), typeof(RowsGrid),
        new PropertyMetadata(null, (grid, _) => ((RowsGrid)grid).Rebuild()));

    public IReadOnlyList<string>? ColumnNames
    {
        get => (IReadOnlyList<string>?)GetValue(ColumnNamesProperty);
        set => SetValue(ColumnNamesProperty, value);
    }

    public RowsGrid()
    {
        AutoGenerateColumns = false;
        IsReadOnly = true;
    }

    private void Rebuild()
    {
        Columns.Clear();
        var names = ColumnNames;
        if (names is null) return;
        for (var at = 0; at < names.Count; at++)
        {
            Columns.Add(new DataGridTextColumn
            {
                Header = names[at],
                Binding = new Binding($"[{at}]") { Mode = BindingMode.OneTime },
                MaxWidth = 420,
            });
        }
    }
}
