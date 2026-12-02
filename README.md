# Basketball Game Data Pipeline

A local pipeline for NBA box scores and play-by-play, with a one-time 2026 WNBA box-score and play-by-play archive. The original data is saved as JSON and the tables are stored as Parquet files that you can query with DuckDB.

## Local data layout

```text
data/
├── nba/
│   ├── raw/box_scores/
│   ├── raw/play_by_play/
│   ├── player_games/
│   ├── events/
│   └── sync_runs/
└── wnba/
    ├── raw/box_scores/
    ├── raw/play_by_play/2026/
    └── events/
```

NBA player-game files have one row per listed player per game, including players who didn't enter. NBA and WNBA event files have one row per play and one Parquet file per game. The WNBA play-by-play archive bundles event records and box scores, and the standalone WNBA box scores are in `data/wnba/raw/box_scores/`. The WNBA archive manifest uses paths relative to its season folder. Local data is ignored by Git.

## Run in VS Code

Select the project's `.venv` as the Python interpreter and install the packages in `requirements.txt`. To save the November 17, 2025 Heat–Knicks box score and build its NBA player table, run:

```sh
python download_game.py 0022500244
python player_games.py 0022500244
```

Pass another 10-digit NBA game ID to work on a different game. Run `player_games.py` without a game ID to process all saved NBA box scores. A source hash lets the script reuse current files and rebuild only the game whose source has changed.

## Query with DuckDB

To see Miami's players ranked by minutes, run:

```sql
SELECT player_name, starter, minutes_raw, minutes_seconds
FROM read_parquet('data/nba/player_games/*.parquet')
WHERE game_id = '0022500244'
  AND team = 'MIA'
  AND played IS TRUE
ORDER BY minutes_seconds DESC;
```

To see every play in the same game in feed order, run:

```sql
SELECT period, clock, event_type, description
FROM read_parquet('data/nba/events/0022500244.parquet')
ORDER BY event_sequence;
```

Use `data/wnba/events/*.parquet` to query the WNBA archive, or point DuckDB at one game's file. `event_id` is unique within each game, and `event_sequence` follows the order in the saved feed. `event_type`, `event_subtype`, and player and team IDs follow the named source. `clock_seconds` expresses the time remaining in the period. Every row keeps the original event object in `source_event`. Where supplied, shot coordinates use the grid named in `coordinate_system`.

## Build events from local JSON

From the project root, run:

```sh
python events.py nba
python events.py wnba
```

Both commands read local files. They reuse Parquet that matches the source and rebuild only affected games. The WNBA command uses the existing archive and can be rerun to rebuild the tables from it.

## Export WNBA box scores from the local archive

```sh
python wnba_box_scores.py 2026
```

The export reads the saved WNBA season archive and writes one `boxscore_<game_id>.json` file per game. Each file keeps the original team and player statistics and records their source. The command checks the archive checksums and final scores and reuses matching output files. It runs locally from the existing archive.

## Sync a whole NBA date

```sh
python sync_games.py 2025-11-17
```

The script reads the NBA scoreboard, downloads games marked final, and writes one player table and one event table per game. It validates the saved play-by-play against the box score's game ID, final period, and final score. Scoreboards and reports are saved to `data/nba/sync_runs/`. Older reports retain the paths recorded at the time they ran.

The exit code is 0 for a complete date, 1 for a source or processing error, and 2 for a date with games still pending. Running the command again reuses the finished games. To fill raw play-by-play gaps for saved regular-season boxes specifically, run `python play_by_play.py --season 2026`, followed by `python events.py nba` to build the event tables.

## Nightly NBA sync

```sh
python sync_games.py --nightly
```

Nightly mode targets the previous calendar date in America/New_York and also checks the two earlier dates for incomplete runs or missing files. Games that finish after midnight can still belong to the previous NBA game date. For older gaps, pass the date explicitly. The 2026 WNBA snapshot is a one-time archive.
