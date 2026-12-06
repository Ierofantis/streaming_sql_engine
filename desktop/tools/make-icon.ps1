# Draws the app's icon and writes src\StreamingSql.Desktop\app.ico (and docs\icon.png to look at).
# RowReaper: a scythe over three rows, in the colours of the app, on its dark panel.
#   powershell -ExecutionPolicy Bypass -File tools\make-icon.ps1
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Drawing
$root = Split-Path $PSScriptRoot -Parent

function New-Rounded([single]$x, [single]$y, [single]$w, [single]$h, [single]$r) {
    $path = New-Object System.Drawing.Drawing2D.GraphicsPath
    $d = 2 * $r
    $path.AddArc($x, $y, $d, $d, 180, 90)
    $path.AddArc($x + $w - $d, $y, $d, $d, 270, 90)
    $path.AddArc($x + $w - $d, $y + $h - $d, $d, $d, 0, 90)
    $path.AddArc($x, $y + $h - $d, $d, $d, 90, 90)
    $path.CloseFigure()
    $path
}

function New-Picture([int]$size) {
    $bitmap = New-Object System.Drawing.Bitmap $size, $size, ([System.Drawing.Imaging.PixelFormat]::Format32bppArgb)
    $g = [System.Drawing.Graphics]::FromImage($bitmap)
    $g.SmoothingMode = 'AntiAlias'
    $g.PixelOffsetMode = 'HighQuality'
    $g.Clear([System.Drawing.Color]::Transparent)
    $g.ScaleTransform($size / 64.0, $size / 64.0)          # everything below is drawn on a 64 by 64 grid

    $panel = New-Object System.Drawing.SolidBrush ([System.Drawing.ColorTranslator]::FromHtml('#171c26'))
    $g.FillPath($panel, (New-Rounded 1 1 62 62 14))
    $edge = New-Object System.Drawing.Pen ([System.Drawing.ColorTranslator]::FromHtml('#3d4860')), 1.5
    $g.DrawPath($edge, (New-Rounded 1.75 1.75 60.5 60.5 13.25))

    # The rows: colour, left, top, width.
    $rows = @(@('#4f97d8', 10, 30, 27), @('#3fae7b', 16, 40, 25), @('#c98f2e', 10, 50, 17))
    foreach ($row in $rows) {
        $brush = New-Object System.Drawing.SolidBrush ([System.Drawing.ColorTranslator]::FromHtml($row[0]))
        $g.FillPath($brush, (New-Rounded $row[1] $row[2] $row[3] 7 3.5))
    }

    # The scythe that reaps them: a handle down the right side, a blade sweeping left over the rows.
    $handle = New-Object System.Drawing.Pen ([System.Drawing.ColorTranslator]::FromHtml('#a3aec2')), 4
    $handle.StartCap = 'Round'; $handle.EndCap = 'Round'
    $g.DrawLine($handle, 45, 11, 53, 55)
    $blade = New-Object System.Drawing.Drawing2D.GraphicsPath
    $blade.AddBezier(48, 9, 30, 3, 14, 9, 7, 25)
    $blade.AddBezier(7, 25, 17, 17, 31, 15, 46, 18)
    $blade.CloseFigure()
    $g.FillPath((New-Object System.Drawing.SolidBrush ([System.Drawing.ColorTranslator]::FromHtml('#e6eaf2'))), $blade)
    $g.Dispose()
    $bitmap
}

$sizes = 16, 20, 24, 32, 40, 48, 64, 256
$pngs = foreach ($size in $sizes) {
    $stream = New-Object System.IO.MemoryStream
    $picture = New-Picture $size
    $picture.Save($stream, [System.Drawing.Imaging.ImageFormat]::Png)
    $picture.Dispose()
    , $stream.ToArray()
}

# An .ico file: a short header, one entry per size, then the pictures (as PNG).
$ico = New-Object System.IO.MemoryStream
$w = New-Object System.IO.BinaryWriter $ico
$w.Write([uint16]0); $w.Write([uint16]1); $w.Write([uint16]$sizes.Count)
$offset = 6 + 16 * $sizes.Count
for ($i = 0; $i -lt $sizes.Count; $i++) {
    $w.Write([byte]($sizes[$i] % 256)); $w.Write([byte]($sizes[$i] % 256))   # 256 is written as 0
    $w.Write([byte]0); $w.Write([byte]0)
    $w.Write([uint16]1); $w.Write([uint16]32)
    $w.Write([uint32]$pngs[$i].Length); $w.Write([uint32]$offset)
    $offset += $pngs[$i].Length
}
foreach ($png in $pngs) { $w.Write($png) }
$w.Flush()
[System.IO.File]::WriteAllBytes((Join-Path $root 'src\StreamingSql.Desktop\app.ico'), $ico.ToArray())

# A sheet with the large picture and the small sizes side by side, to judge it by eye.
$sheet = New-Object System.Drawing.Bitmap 480, 280
$g = [System.Drawing.Graphics]::FromImage($sheet)
$g.Clear([System.Drawing.ColorTranslator]::FromHtml('#e8e8e8'))
$g.FillRectangle((New-Object System.Drawing.SolidBrush ([System.Drawing.ColorTranslator]::FromHtml('#0e121a'))), 240, 0, 240, 280)
$x = 12
foreach ($side in 0, 240) {
    $g.DrawImage((New-Picture 128), $side + 12, 12)
    $x = $side + 12
    foreach ($size in 48, 32, 24, 16) { $g.DrawImage((New-Picture $size), $x, 170); $x += $size + 12 }
}
$g.Dispose()
$sheet.Save((Join-Path $root 'docs\icon.png'), [System.Drawing.Imaging.ImageFormat]::Png)
Write-Host "Icon written: $($ico.Length) bytes, sizes $($sizes -join ', ')"
