# Ten-Year Capital Strategy chart style

A chart style modeled on the charts in OMB's [Ten-Year Capital Strategy, Fiscal Years 2026-2035](https://www.nyc.gov/assets/omb/downloads/pdf/exec25/typ5-25.pdf) (TYCS).
It's for charts that sit next to the TYCS, not a default for every chart.

`tycs_style.py` has the style.
`tcol_income_charts.py` uses it when its style picker is set to `tycs_charts`, and writes those PNGs to `data/exports/tycs_charts/`.
To write them all from the command line:

```bash
cd notebooks && python tcol_income_charts.py -- --style tycs_charts
```

## Reference pages

| Printed page | PDF page | What |
|---|---|---|
| I-1 | 3 | four 100% stacked bars (by agency, lifecycle category, service category, and funding source) |
| I-4 | 6 | debt service as a percentage of tax revenue, a line from 2004 to 2035, with a table below |
| 14 | 51 | a pie chart of one agency program's funding, labeled inside its slices, next to a table of the same amounts |

Most agency sections (PDF pages 49-136) have a pie chart like the one on page 51.
The other figures are tables.

## The style

| Element | TYCS | Here |
|---|---|---|
| Title | bold blue (`#27539c`) over a blue rule | same |
| Text under the title | a plain sentence, then a units line such as "($ in millions)" | the chart's subtitle, then "($ in thousands)" on dollar charts |
| Value labels | dollars without a unit suffix ("$33.3") | same ("$92", not "$92k") |
| Data color | one blue for bars (`#3363a7`) and lines (`#045796`); pies shade from dark blue (`#015796`) to light blue (`#a8c7db`) and near-white (`#edf1f6`) | `#3363a7` for income, `#015796` for cost, light blue `#a8c7db` for context, and gray (`#8c8c8c`) for resources |
| Axes | a left axis with ticks and no grid (bars); a boxed frame with light gridlines (line) | left and bottom axes with ticks, light gridlines on the value axis |
| Text | dark gray (`#231f20`) | same |
| Tables | blue bold headers, blue rule under the header | same |
| Fonts | the PDF embeds Arial, Myriad Pro, and Classico | Arial throughout |

Colors were sampled from the PDF, rendered at 200 to 300 dpi.
The gray for resources isn't a TYCS data color.
Series that share a blue are told apart by marker shape or line style.

## Where it departs from the TYCS

- Notes and sources stay on each image. The TYCS leaves them to the page text, but these PNGs get pasted on their own.
- The TYCS has no maps. The NTA map's classes run from a navy darker than any TYCS blue (`#003660`) for the lowest income share to the pie's light blue (`#a8c7db`) for the highest, through `#015796` and `#548fb8` (halfway between the pie blues). Dark marks the NTAs furthest below the cost of living. Non-residential NTAs are a TYCS gray (`#c8c7c7`).
