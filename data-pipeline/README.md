# Monthly NEON data refresh

The dashboard doesn't call NEON from the browser. Instead, a GitHub Action
(`.github/workflows/refresh-data.yml`) runs `data-pipeline/ingest.js` once a
month. The script downloads any new NEON data and commits small JSON files to
`data/`, and GitHub Pages then serves those files with the site.

## What gets pulled

| NEON product | Used for |
|---|---|
| DP1.10043.001 Mosquitoes sampled from CO2 traps | Monthly and annual mosquito counts per site, species catch, and the species behind each pathogen test |
| DP1.10041.001 Mosquito pathogen status | Per-site, per-species pathogen tests: mosquitoes tested and positive pools |

Files written:

- `data/neon_mosquito_snapshot.json`: what the page reads
- `data/manifest.json`: refresh time, latest month available, and any warnings
- `data/neon_cache/`: per-site, per-month summaries, so each run only downloads new months

## Schedule

The Action runs at 09:17 UTC on the 3rd of each month. To change that, edit the
`cron` line in the workflow file and the matching `nextMonthlyRefresh()` in
`index.html`. You can also start a run any time from the repository's
**Actions** tab: choose **Refresh NEON data (monthly)**, then **Run workflow**.

## One-time setup

1. Open **Settings > Actions > General > Workflow permissions** and choose
   **Read and write permissions**, so the Action can commit the data.
2. Recommended: get a free NEON API token at data.neonscience.org (My Account),
   then add it under **Settings > Secrets and variables > Actions** as
   `NEON_API_TOKEN`. Without a token the first download is much slower.
3. Run the workflow once by hand from the Actions tab. The first run downloads
   every site-month since 2014 and can take a few hours. If it hits the per-run
   cap (`MAX_NEW_MONTHS`), the next run continues from where it stopped.

## Running locally

```
node data-pipeline/ingest.js            # Node 18+, no npm install needed
NEON_START_YEAR=2022 node data-pipeline/ingest.js   # a quick, smaller pull
```

## How the numbers are defined

- **Tested**: the number of mosquitoes in the pools tested for that pathogen.
- **Positive**: the number of pools that tested positive. A pool holds up to
  about 50 mosquitoes of one species. Replicate tests of the same vial count once.
- **Infection rate** on the page is Positive ÷ Tested × 100, which is the
  minimum infection rate (MIR) expressed per 100 mosquitoes.
- **Monthly mosquitoes**: the average catch per trap-night in each calendar
  month, across all sampled years. Counts are scaled up from NEON's weighed
  subsample to the whole catch.

Sites without NEON pathogen results keep showing the bundled sample values, and
the page labels them that way.
