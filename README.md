# NBA Game Data Pipeline

A local data pipeline for NBA player minutes and starts. It saves final NBA box scores, builds one row per listed player per game, and queries the individual game Parquet files together with DuckDB.

## Run in VS Code

Select the project's .venv as the Python interpreter and install the packages in requirements.txt.

1. Run `download_game.py` to save the Nov. 17, 2025 Heat–Knicks box score. An existing download is reused.
2. Run `player_games.py` to add new or corrected box scores from `data/raw/` to `data/player_games/`.

To add a different game, pass its ten-digit NBA game ID to the downloader. In the project terminal with .venv active, for example:

```sh
python download_game.py 0022500244
python player_games.py 0022500244
```

## Query player minutes

Open the DuckDB command-line client by running `duckdb` in the project terminal. This query shows Miami's players ranked by minutes in the Heat–Knicks game.

```sql
SELECT player_name, starter, minutes_raw, minutes_seconds
FROM read_parquet('data/player_games/*.parquet')
WHERE game_id = '0022500244'
  AND team = 'MIA'
  AND played IS TRUE
ORDER BY minutes_seconds DESC;
```

## Sync a whole NBA date

In the project terminal with .venv active, enter the NBA game date in Eastern time.

```sh
python sync_games.py 2025-11-17
```

The script reads the NBA scoreboard, downloads the final games, and adds their player rows to Parquet. You can run it again for the same date. It reuses valid box scores and skips current Parquet files. A game in progress is recorded as pending, so rerun the same date after it finishes. The NBA scoreboard response and a per-game receipt are saved under `data/sync_runs/`.

The exit code is 0 for a complete date, 1 for a source or processing error, and 2 for a date with games pending. A saved box score is kept as the raw source. Refetching stat corrections is a separate workflow.

## Nightly sync

```sh
python sync_games.py --nightly
```

Nightly mode uses the previous calendar date in America/New_York, regardless of the Mac's local time zone. It also checks the two earlier dates when a run was missed, the latest report is pending or failed, or a saved game file is missing. Games enter the player table only after the NBA marks them final. A game that finishes after midnight can still belong to the preceding NBA game date.

Dates older than the retry window can be rerun by passing the date explicitly. Complete dates keep their validated JSON and Parquet files, and automatic stat-correction refreshes are outside this job.

## Data checks

- The table expects one row for each NBA game ID and player ID. It checks the requested game against its filename and requires a final status.
- A box score can list players who did not appear. The table retains that distinction. Filter to `played IS TRUE` to count appearances. Missing participation flags remain unknown.
- The table keeps the original NBA duration alongside the converted seconds. Kel'el Ware's `PT30M41.00S` is 1,841 seconds, which matches the [official 30:41](https://statsdmz.nba.com/pdfs/20251117/20251117_NYKMIA.pdf).
- Each NBA game ID has one Parquet file in `data/player_games/`. The build compares a hash of the raw JSON with the hash stored in Parquet. Existing games with identical sources are skipped. A correction replaces only that game's file after validation. The local raw and Parquet files are covered by `.gitignore`.
