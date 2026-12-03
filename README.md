# NM drought vs water level dashboard

Compares New Mexico groundwater levels with the U.S. Drought Monitor and PRISM precipitation.

## Publish on GitHub Pages
1. Create a repository and put the contents of this folder at its root. Keep the `.nojekyll` file; it can be hidden in your file browser, so `git add -A` is the safest way to include it.
2. In the repository, go to **Settings > Pages**, choose **Deploy from a branch**, then the `main` branch and the `/ (root)` folder.
3. The site appears at `https://<user>.github.io/<repository>/` within a few minutes. There is no build step.

## What's here
| Path | Purpose |
|---|---|
| `index.html` | The page |
| `assets/app.js`, `app.css`, `boot.js` | Application code and styles |
| `assets/data.js` | Aquifer extents, study areas and well attributes |
| `assets/usdm-data.js` | Stored U.S. Drought Monitor figures: 33 counties, 85 HUC-8s, the state |
| `assets/usdm-huc10.js` | Drought Monitor figures for 572 HUC-10s, computed from the weekly maps; loaded only when a HUC-10 is selected |
| `assets/stations.js` | Stored list of precipitation stations, so they draw as soon as the page opens |
| `kriged/` | Kriged HUC-8 models and HUC-10 results, HUC-10 boundaries |
| `literature-readings.csv` | Readings from NMBGMR open-file reports the API lacks |
| `nm-site-metadata.json` | Site details for the raw-data download |
| `tools/refresh_usdm.py` | Updates the stored Drought Monitor figures: `python tools/refresh_usdm.py`, then commit |
| `tools/refresh_usdm_huc10.py` | Run after the one above to add the same weeks for HUC-10s, then commit |
| `tools/refresh_stations.py` | Updates the stored station list: `python tools/refresh_stations.py`, then commit |

Wells, water levels, boundaries and PRISM are read live from their services when the page runs.

## HUC-10 Drought Monitor figures
The Drought Monitor publishes figures for counties, HUC-8s and states, not HUC-10s. These are computed from its 1,400 weekly map files on a grid of about 450 m, over the New Mexico part of each HUC-10. Checked against published figures: all 33 counties in all weeks differ by 0.05 percentage points on average and at most 3.9; HUC-10s rolled up to the 36 HUC-8s fully inside the state differ by 0.04 on average and at most 2.5.

## Shared methods
Which readings count (pumping or affected readings, jumps from a well's own record and likely pumped winter readings left out; artesian depths kept), water years for levels and precipitation, Nov–Feb winters, one value per well per year (the median of its monthly means), the trend test (Theil–Sen with a tie- and autocorrelation-corrected Mann–Kendall, p ≤ 0.05), the matched-wells composite (Huber fit), the drought link (best lag of 1–15 years, kept only when it beats 300 shuffled precipitation records at p ≤ 0.05) and the sign of rates (+ = rising) are the same in every NM water app: `assets/nm-water-methods.js`.

## Sources
U.S. Drought Monitor: jointly produced by the National Drought Mitigation Center at the University of Nebraska-Lincoln, the United States Department of Agriculture, and the National Oceanic and Atmospheric Administration. Precipitation: PRISM Group, Oregon State University, read through RCC-ACIS. Water levels: NM Unified Water Data API.
