# Recall Radar

**Do owner complaints spike before a vehicle recall? A daily, orchestrated pipeline over public NHTSA data that measures it.**

Every day the U.S. safety regulator (NHTSA) republishes every complaint owners have filed and every recall
manufacturers have reported. Recall Radar loads both, watches for one pattern (complaints about one part of one
vehicle line running at three times their usual rate) and then checks its own work against history: when that
pattern appeared in the past, did a recall follow?

I spent two years as an Audi service technician before moving into data. The complaint text in this dataset reads
like the repair orders I used to work from, which is why I picked it.

**Live dashboard: [huggingface.co/spaces/ASokirka/recall-radar](https://huggingface.co/spaces/ASokirka/recall-radar)**

![Dashboard](docs/dashboard.jpg)

## What it found

Run of 16 December 2026, complaints received January 2020 to December 2026:

| | |
|---|---|
| Complaints analysed | 441,468 (636,326 complaint-component rows) |
| Recall campaigns | 13,833 |
| Alerts followed by a recall within 12 months | **13.0%** (46 of 353) |
| Same figure for any series, alert or not (base rate) | 8.6% |
| Recalls with prior complaints that were flagged first | **15.1%** (180 of 1,194) |
| Median warning for those | 8 months |
| Series spiking in the latest complete month, no recent recall | 9 |

**The honest reading:** the signal is real but weak. An alert makes a recall about 1.5 times more likely than
chance, and it misses most recalls, because most recalls come from manufacturer testing rather than from a wave of
owner complaints. It does catch some large ones early: the 2024 Honda steering recall (1.7M vehicles) was flagged
8 to 12 months ahead across five models, and the 2024 Ford Explorer trim recall (1.9M vehicles) 11 months ahead.
The dashboard shows the hit rate next to the hits so the hits are not mistaken for the rule.

Two things that would have inflated the numbers were removed on purpose:

- **Echo alerts.** Complaints jump *after* a recall is in the news. 218 alerts that followed a recall within a year
  are counted separately and excluded from the hit rate.
- **The unfinished month.** The current month is always partial, so nothing is judged on it.

## How it works

```mermaid
flowchart LR
    N[NHTSA flat files<br/>republished daily] --> I[Python ingest<br/>layout + row reconciliation]
    I --> R[(raw<br/>text, as published)]
    R --> S[staging<br/>typed, vehicles only]
    S --> M[intermediate<br/>dense monthly series + signal]
    M --> T[marts<br/>emerging, backtests, summary]
    T --> D[dashboard/data.json<br/>static dashboard]
    subgraph Dagster daily schedule, 12:00 UTC
      I
      R
      S
      M
      T
      D
    end
```

| Layer | Tool | What happens |
|---|---|---|
| Orchestration | Dagster | One asset per raw file, the dbt project as assets, a dashboard export asset, a daily schedule |
| Ingest | Python, requests | Download only when NHTSA's `Last-Modified` changes; land every column as text |
| Warehouse | DuckDB | Single file, no server |
| Transform | dbt | staging, intermediate, marts; the signal thresholds live in `dbt_project.yml` vars |
| Dashboard | Static HTML, inline SVG | Reads one JSON file of aggregates; no build step |
| CI | GitHub Actions | Lands a synthetic NHTSA and runs the real dbt project on it |

## Data quality

The failure this project is built to avoid is a pipeline that keeps running and quietly reports wrong numbers.

- **Schema drift stops the load.** NHTSA files have no header row and gained two columns in April 2026. Every line
  must have exactly the documented number of fields or nothing is loaded.
- **Row reconciliation at each hop.** Lines in the file must equal rows landed; raw vehicle complaints must equal
  staged complaints (a dbt test); the dense month spine must not invent or lose a complaint (a dbt test).
- **Blocking volume check.** These files only grow. A file that lost more than 2% of its rows fails the run before
  dbt starts.
- **Freshness check.** A warning when NHTSA has not republished for five days.
- **Zero is a value.** A month with no complaints is a real zero, so every series gets a full month spine before
  any window function runs. Without it a rolling window silently spans the wrong months.
- **Idempotent.** A rerun with unchanged source files downloads nothing and reloads nothing.
- **17 dbt tests and 30 pytest tests.** The pytest suite plants three vehicle lines with known behaviour (one spikes
  before its recall, one is steady, one is spiking now) and asserts the exact month and ratio the SQL must produce.

### Privacy

The complaint file carries the consumer's city, a partial VIN, dealer contact details and the vehicle operator's
name. None of the analysis needs them, so they are dropped at ingest and never reach the warehouse (there is a test
for that). The dashboard export contains aggregates only, no complaint text.

## The signal, exactly

For each make, model and component group, each month:

- `recent` = complaints in the last 3 months
- `baseline` = average complaints per 3 months over the 24 months before that
- flagged when `recent >= 15` and `recent / (baseline + 1) >= 3`, and only with a full 24-month baseline

The `+ 1` keeps a brand-new problem (baseline of zero) finite and stops a jump from 1 to 4 complaints from counting
as a quadrupling. All five numbers are dbt vars; change one and both the live signal and the backtest follow.

## Run it

```bash
python -m venv .venv
.venv/Scripts/activate        # Windows; on macOS/Linux: source .venv/bin/activate
pip install -e ".[dev]"

dagster dev -m recall_radar.definitions     # open http://localhost:3000, materialize all
# or without the UI:
dagster job execute -m recall_radar.definitions -j daily_refresh

python -m http.server 8000 --directory dashboard    # then open http://localhost:8000
pytest -q
```

The first run downloads about 140 MB from `static.nhtsa.gov` and takes a couple of minutes; later runs take
seconds unless NHTSA has published new files.

## Limits

- Complaints are unverified owner reports. A spike can be a real defect, a news story, a class-action notice or a
  popular forum thread.
- Complaints are matched to recalls by make, model and NHTSA's top-level component group. That is coarse: a
  steering recall is credited to any steering spike on that model.
- Complaint counts are not adjusted for how many vehicles are on the road, so high-volume models are easier to flag.
- History starts in 2020, so the backtest can only judge recalls from mid-2022 on.
- This is a portfolio project, not safety advice. Check a vehicle at [nhtsa.gov/recalls](https://www.nhtsa.gov/recalls).

## Data

NHTSA Office of Defects Investigation flat files, U.S. government public domain:
[complaints](https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt) and [recalls](https://static.nhtsa.gov/odi/ffdd/rcl/RCL.txt) layouts.
