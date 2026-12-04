---
name: File Compare
description: A dark monitoring dashboard for one file-comparison join, with a side query editor.
colors:
  file-a-amber: "#c98f2e"
  file-b-sky: "#4f97d8"
  output-green: "#3fae7b"
  memory-violet: "#9a80e6"
  difference-coral: "#ec7a66"
  difference-wash: "rgba(236, 122, 102, 0.16)"
  focus-blue: "#9cc4ff"
  ground: "#0e121a"
  bar: "#0a0d13"
  panel: "#171c26"
  raised: "#1e2532"
  hover: "#252d3c"
  line: "#2a3242"
  line-strong: "#3d4860"
  text: "#e6eaf2"
  muted: "#a3aec2"
  faint: "#8591a8"
typography:
  display:
    fontFamily: "Segoe UI Variable Text, Segoe UI, system-ui, -apple-system, Helvetica Neue, sans-serif"
    fontSize: "30px"
    fontWeight: 600
    lineHeight: 1.1
    letterSpacing: "-0.01em"
    fontFeature: "tnum"
  headline:
    fontFamily: "Segoe UI Variable Text, Segoe UI, system-ui, -apple-system, Helvetica Neue, sans-serif"
    fontSize: "14px"
    fontWeight: 600
    lineHeight: 19px
  title:
    fontFamily: "Segoe UI Variable Text, Segoe UI, system-ui, -apple-system, Helvetica Neue, sans-serif"
    fontSize: "13px"
    fontWeight: 600
    lineHeight: 19px
  body:
    fontFamily: "Segoe UI Variable Text, Segoe UI, system-ui, -apple-system, Helvetica Neue, sans-serif"
    fontSize: "13px"
    fontWeight: 400
    lineHeight: 19px
    fontFeature: "tnum"
  label:
    fontFamily: "Segoe UI Variable Text, Segoe UI, system-ui, -apple-system, Helvetica Neue, sans-serif"
    fontSize: "12px"
    fontWeight: 500
    lineHeight: 19px
  mono:
    fontFamily: "Cascadia Mono, Cascadia Code, Consolas, SF Mono, Menlo, monospace"
    fontSize: "12px"
    fontWeight: 400
    lineHeight: 19px
rounded:
  xs: "2px"
  sm: "3px"
  md: "4px"
spacing:
  xs: "4px"
  sm: "6px"
  gap: "8px"
  inset: "12px"
  row: "14px"
  bar: "16px"
components:
  button:
    backgroundColor: "{colors.raised}"
    textColor: "{colors.text}"
    rounded: "{rounded.md}"
    padding: "0 10px"
    height: "30px"
  button-hover:
    backgroundColor: "{colors.hover}"
  button-active:
    backgroundColor: "{colors.line}"
  button-primary:
    backgroundColor: "{colors.text}"
    textColor: "{colors.ground}"
    rounded: "{rounded.md}"
    padding: "0 10px"
    height: "30px"
  button-primary-hover:
    backgroundColor: "#ffffff"
  button-primary-running:
    backgroundColor: "transparent"
    textColor: "{colors.difference-coral}"
  button-quiet:
    backgroundColor: "transparent"
    textColor: "{colors.muted}"
    rounded: "{rounded.md}"
    padding: "0 6px"
    height: "30px"
  button-quiet-hover:
    backgroundColor: "{colors.hover}"
    textColor: "{colors.text}"
  input:
    backgroundColor: "{colors.ground}"
    textColor: "{colors.text}"
    rounded: "{rounded.md}"
    padding: "0 8px"
    height: "30px"
  select:
    backgroundColor: "{colors.ground}"
    textColor: "{colors.text}"
    rounded: "{rounded.md}"
    padding: "0 6px"
    height: "30px"
  panel:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.text}"
    rounded: "{rounded.md}"
  side-badge:
    textColor: "{colors.ground}"
    rounded: "{rounded.sm}"
    size: "18px"
  tab:
    backgroundColor: "transparent"
    textColor: "{colors.muted}"
    padding: "0 10px"
    height: "28px"
  tab-selected:
    textColor: "{colors.text}"
  grid-header:
    backgroundColor: "{colors.raised}"
    textColor: "{colors.muted}"
    padding: "5px 12px"
  grid-cell-differs:
    backgroundColor: "{colors.difference-wash}"
    textColor: "#ffc9bf"
  tooltip:
    backgroundColor: "#05070b"
    textColor: "{colors.text}"
    rounded: "{rounded.md}"
    padding: "6px 8px"
---

# Design System: File Compare

## Overview

**Creative North Star: "The Instrument Panel for One Join"**

File Compare observes a single join the way a monitoring tool observes a service. The screen is a dark ink-blue ground carrying slightly lighter titled panels, each separated from the ground by a hairline border and an 8px gutter. A fixed query editor sits on the left; stat panels, the join flow, two time series and the result table fill the right. Nothing on the screen is decorative: every panel holds a control, a live figure or data.

Colour belongs to the data. Four entities each own one hue everywhere they appear, whether as a badge, a progress bar, a chart line or a legend key. Chrome stays in ten blue-grey neutrals, and the one emphatic control, Run, is the lightest surface on the screen instead of a coloured one. Type is the operating system's own UI face at a compact 13px with tabular numerals, so figures hold their columns while they change.

Density is compact but measured: 30px controls, 36px panel heads, 12px panel insets. Motion exists only to report change; an idle screen is still.

**Key Characteristics:**
- Dark ink-blue ground, titled panels one tonal step lighter, hairline borders, no shadows on resting surfaces.
- Colour follows the entity: amber is file A, sky blue is file B, green is output, violet is memory.
- Coral appears only for differences, errors and the Stop state.
- System UI type with tabular numerals; monospace only for paths, SQL and cell data.
- Small radii (4px surfaces, 3px marks), 8px gutters, 30px controls.
- Motion reports data; nothing animates when idle.

## Colors

A blue-grey neutral ladder for chrome, and five mid-lightness data hues that were validated for colour-blind separation and for contrast against the panel surface.

### Primary
- **File A Amber** (`file-a-amber`): everything that stands for file A. The A badge, the "Stream file A" bar, the reading-A segments of the throughput line, its legend key.
- **File B Sky** (`file-b-sky`): everything that stands for file B. The B badge, the "Index file B" bar, the reading-B segments of the throughput line, its legend key. Also tints text selection at 40% alpha.

### Secondary
- **Output Green** (`output-green`): the joined output. The rows-out badge and bar, and by extension a run that completed: the "done" status text and the done dot in the runs table.
- **Memory Violet** (`memory-violet`): memory only. The memory time series and the peak-memory bars in the runs table.

### Tertiary
- **Difference Coral** (`difference-coral`): differing cells, validation and run errors, the error banner border and icon, and the Run button while it reads Stop.
- **Difference Wash** (`difference-wash`): the same coral at 16% alpha, used as the fill behind differing cells and the error banner. It deepens to 26% alpha on row hover.
- **Focus Blue** (`focus-blue`): the keyboard focus outline (2px, 1px offset) and the text caret. It is not a data colour and never fills a surface.

### Neutral
- **Bar** (`bar`): the sticky top bar, the darkest surface.
- **Ground** (`ground`): the page, and every inset well: inputs, selects, the SQL block, progress tracks, memory bar tracks. Also the ink on light fills (primary button, side badges).
- **Panel** (`panel`): every titled panel. Chart hover points are ringed in it.
- **Raised** (`raised`): default buttons, table headers, hovered table rows, the hovered or checked radio row.
- **Hover** (`hover`): the hover state of default and quiet buttons.
- **Line** (`line`): hairline borders on panels, table row rules, chart grid lines, the pressed button fill.
- **Line Strong** (`line-strong`): control borders (buttons, inputs, selects, tooltip) and the scrollbar thumb.
- **Text** (`text`): primary text, the primary button fill, the selected-tab underline.
- **Muted** (`muted`): labels, units, legends, secondary values, chart markers.
- **Faint** (`faint`): hints, empty states, axis ticks, placeholders, the control border on hover.

### Named Rules
**The Entity Colour Rule.** A hue names an entity, not a component. Amber is file A, sky blue is file B, green is output, violet is memory, wherever they appear. A new chart, bar or badge takes the colour of the thing it measures; it never gets a fresh hue for variety.

**The Coral Reserve Rule.** Coral means something differs, something failed, or pressing this will stop the run. It is never used for emphasis, branding or a fifth data series.

**The Light Primary Rule.** The primary action is filled with the text colour and inked with the ground colour. Data hues never fill a button.

## Typography

**Display Font:** Segoe UI Variable Text (with Segoe UI, system-ui, -apple-system, Helvetica Neue, sans-serif)
**Body Font:** the same stack
**Label/Mono Font:** Cascadia Mono (with Cascadia Code, Consolas, SF Mono, Menlo, monospace)

**Character:** The platform's own UI face, small and even, with tabular numerals switched on for the whole document. Hierarchy comes from weight and colour far more than from size: apart from the stat figures, everything sits between 11px and 14px.

### Hierarchy
- **Display** (600, 30px, 1.1, -0.01em): the four stat figures only. Drops to 24px below 760px. The unit beside it is body size, weight 400, muted.
- **Headline** (600, 14px): the screen name in the breadcrumb.
- **Title** (600, 13px): panel titles. Stat panel titles use the same size at weight 500 in muted, so the figure leads.
- **Body** (400, 13px, 19px line): controls, status line, lane names and values, radio labels. Buttons and tabs use it at weight 500.
- **Label** (500, 12px, muted): field labels and legends. The same 12px at weight 400 in faint carries hints, panel notes, sub-lines and empty states. Chart axis text is 11px.
- **Mono** (400, 12px): file paths, the generated SQL (line-height 1.55), result and preview cells, numeric columns of the runs table, the equals sign between key columns.

### Named Rules
**The Tabular Figures Rule.** Tabular numerals are on everywhere. A figure that updates must never change the width of its neighbours.

**The Mono Is Data Rule.** Monospace marks text that comes from the user's files or will be executed: paths, SQL, cell values, measured numbers in tables. Interface copy is never monospace.

## Layout

A sticky top bar (48px minimum, 16px side padding) over a two-column grid: a 384px editor column and a fluid dashboard column, with an 8px gutter and 8px page padding. The editor is sticky under the bar and scrolls on its own when taller than the viewport.

The dashboard stacks full-width rows separated by the same 8px: four equal stat panels, the join flow panel, two equal chart panels (188px plot height), the table panel (120 to 380px, scrolls inside), the runs panel (72 to 260px). Each join flow lane is a four-column row: step number, name with badge (150px), track, value.

Inside panels the rhythm is 12px horizontal inset, a 36px head, and 14px between form rows. Inline gaps are 6px between a control and its neighbour, 8px between badge and label.

Responsive behaviour:
- Below 1180px the editor leaves its column and stacks above the dashboard, no longer sticky.
- Below 760px the top bar wraps and the status line takes its own row, the strategy label hides, stats go two-up, charts stack, lanes put the track on a second row, and panel heads wrap.

## Elevation & Depth

Depth is tonal. Surfaces step from bar to ground to panel to raised to hover, and hairline borders draw the edges. Wells (inputs, SQL, tracks) drop back to the ground colour inside a panel, which reads as recessed without any inner shadow.

### Shadow Vocabulary
- **Floating tooltip** (`box-shadow: 0 6px 18px rgba(0, 0, 0, 0.5)`): the chart tooltip only, the one element that floats above the panels and follows the pointer.

### Named Rules
**The Flat Panel Rule.** Panels, buttons and inputs carry no shadow in any state. A shadow means "this is floating over the dashboard" and belongs to transient overlays.

## Shapes

Small, consistent corners: 4px on panels, buttons, inputs, selects, the SQL block, the banner and the tooltip; 3px on side badges and progress tracks; 2px on the memory bars. Progress fills are square on the leading edge and rounded on the advancing edge. The only circle is the 8px run-state dot. Borders are always 1px solid; the one 2px line is the selected-tab underline and the focus outline. Icons are 14px stroked line symbols (1.4px stroke, round caps) drawn in the current text colour.

## Components

### Buttons
Quiet, rectangular, 30px tall, with a 14px icon and 6px gap when an icon is present.
- **Shape:** gently squared (4px radius), 1px border.
- **Default:** raised fill, strong-line border, text colour, weight 500, 10px side padding.
- **Primary (Run):** text-colour fill with ground-colour ink, weight 600, 84px minimum width. Hover goes to pure white, pressed to a dimmer grey-blue.
- **Primary while running (Stop):** transparent fill, coral border and text; hover adds the coral wash.
- **Quiet:** no border or fill, muted text, 6px padding; hover adds the hover fill and full text colour. An icon-only variant is 28px wide.
- **Hover / Focus:** fill and border change over 120ms. Focus shows the 2px focus-blue outline. Disabled is 45% opacity with a not-allowed cursor and no hover change.

### Side badges
The signature mark of the system: an 18px square (3px radius) filled with an entity colour and holding one bold 11px character in ground-colour ink. It precedes anything that belongs to file A, file B or the output: source rows, key selects, flow lanes, tabs (16px), table headers (14px).

### Cards / Containers
- **Corner Style:** 4px.
- **Background:** panel on ground.
- **Shadow Strategy:** none; see Elevation & Depth.
- **Border:** 1px line.
- **Internal Padding:** a 36px head with 12px side padding holding the title, an optional faint note, and optional right-aligned legend, tabs or action; body padded 4px 12px 14px. Stat panels are padded 10px 12px 12px and stack title, figure with unit, and a faint sub-line.

### Inputs / Fields
- **Style:** 30px tall wells in the ground colour with a strong-line border and 4px radius. Path inputs are monospace.
- **Hover:** border lightens to faint.
- **Focus:** the global 2px focus-blue outline.
- **Error / Disabled:** an invalid input takes a coral border and its hint line turns coral; disabled selects drop to 50% opacity.
- **Labels and hints:** a 12px muted label above, a 12px faint hint below.
- **Radio rows:** 28px rows; the hovered and the checked row take the raised fill. The radio itself is accented in the text colour.

### Navigation
- **Top bar:** breadcrumb (muted parent, chevron, 14px semibold screen name), a status line that fills the remaining width and truncates, then the strategy select and Run at the right. The status line is muted when idle, text colour while running, green when done, coral on error.
- **Tabs:** 28px text buttons in a panel head, muted by default, text colour on hover; the selected tab takes the text colour and a 2px underline in it.

### Join flow
The signature panel. Three numbered lanes show the files feeding the output: a faint step number, a side badge and name, a 12px track in the ground colour, and a right-aligned value. The fill takes the entity colour and moves to each new reading over 220ms, linearly. The active lane's value brightens from muted to text colour.

### Time-series charts
Canvas plots inside a panel: 1px horizontal grid lines in the line colour, 11px faint axis labels, a 2px round-joined series line with a 10%-alpha area fill beneath it. One line may change colour along its length when the entity being read changes. Reference lines are dashed in faint, phase markers dashed in muted with a muted label. Hover shows a 1px half-opacity crosshair, a 4px point ringed in the panel colour, and the tooltip: near-black (`#05070b`) with a strong-line border, 12px text and a small colour key. Legends sit right-aligned in the panel head as 14 by 2px keys with muted labels.

### Data tables
12px rows with 5px 12px cell padding and 1px row rules. Headers are sticky, raised fill, muted, weight 500. File data cells are monospace, truncate with an ellipsis at 320px, and take the raised fill on row hover. Differing cells take the coral wash and a pale coral text; null cells are faint italic. The runs table uses the UI face for words and monospace for numbers, shows peak memory as an 8px violet bar beside the figure, and marks state with an 8px dot (green done, faint cancelled).

### Banner
The error message: coral wash fill, coral border, an alert icon in coral, wrapping text and a quiet dismiss button.

## Do's and Don'ts

### Do:
- **Do** colour a mark by the entity it measures: amber for file A, sky blue for file B, green for output, violet for memory.
- **Do** put a side badge in front of anything that belongs to file A, file B or the output.
- **Do** keep every new block inside a titled panel on the 8px gutter, with a 1px line border and 4px radius.
- **Do** use the ground colour for wells inside panels: inputs, code, tracks.
- **Do** keep tabular numerals on, and set paths, SQL and cell data in the monospace stack at 12px.
- **Do** build hierarchy with weight (400, 500, 600) and the text, muted, faint ladder before reaching for size.
- **Do** keep the 2px focus-blue outline on every focusable element.
- **Do** honour reduced motion: all transitions are switched off under that preference.

### Don't:
- **Don't** introduce a hue that does not name an entity, and don't reuse an entity's hue for something else.
- **Don't** use coral for emphasis; it means difference, error or stop.
- **Don't** fill a button with a data hue; the primary action is the light one.
- **Don't** put shadows on panels, buttons or inputs; only a floating overlay casts one.
- **Don't** set interface copy in monospace.
- **Don't** animate anything while no run is in progress.
