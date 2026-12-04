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
    ├── player_games/
    └── events/
```

NBA and WNBA player-game files share the same columns and have one row per listed player per game, including players who didn't enter. Event files also share a schema and have one row per play. Both tables use one Parquet file per game. The WNBA play-by-play archive bundles event records and box scores, and the standalone WNBA box scores are in `data/wnba/raw/box_scores/`. The WNBA archive manifest uses paths relative to its season folder. Local data is ignored by Git.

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

Build the same player-game table layout used for NBA from those files.

```sh
python player_games.py --league wnba
```

WNBA player-game and event IDs follow the saved source, so they can be joined within each game. Cast `player_games.player_id` to `VARCHAR` when joining to the event ID column. ESPN box scores report minutes in whole minutes. The table converts them to seconds at that same precision. A missing `played` value means the source did not establish participation.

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

## Official league Stats tables

The NBA sync also collects league Stats for final games. The WNBA collection
is a one-time snapshot that you can run for an archived season. Keep the
existing box-score and event folders for queries that use those feeds.

```sh
python stats_pipeline.py nba 2026-27
python stats_pipeline.py wnba 2026
```

Use `--date 2026-12-01`, `--game 0022600326`, or `--limit 1` to run a small
check. Season tables still cover their whole phase during a small check.
A full run downloads the available games from the official team game log,
including the WNBA preseason and playoffs. For the WNBA All-Star Game and
Commissioner's Cup final, the team logs use official traditional team stats.
The team logs, V3 play-by-play, player profiles and shot defense use consistent
Parquet column types across NBA and WNBA. All six shot-defense categories
share the same defended shooting columns. Category-specific source keys
remain in the original compressed JSON.
Daily NBA runs refresh team game
logs and defensive snapshots once per day. Finished game files and player
profiles are reused. If NBA Stats cannot serve a player bio, the collector
can use the embedded data from that player's public NBA.com profile. The
`source_endpoint` column distinguishes those rows. Use `--refresh` to fetch a corrected or late source
response. For a bounded retry that reuses successful downloads, run
`python stats_pipeline.py nba 2026-27 --timeout 8 --budget 120`.
The timeout sets how long each request waits for data, with a connect timeout
of at most five seconds. The budget stops new network requests after 120
seconds. Use `--local-only` to rebuild Parquet from the saved responses
without making requests. The NBA nightly command also accepts `--timeout`.
Run reports record empty and failed responses separately, so a missing
hustle result is never represented as zero hustle events.

Each league writes compressed source responses and receipts to
`data/<league>/raw/stats/<endpoint>/<season>/` and Parquet under
`data/<league>/stats/<table>/<season>/`.

| Stats source | Parquet tables | One row per |
| --- | --- | --- |
| LeagueGameLog | `team_game_logs` | Team per game |
| BoxScoreTraditionalV3 | `traditional_player_games`, `traditional_team_games`, `traditional_starter_bench` | Player, team, and team starter or bench group per game |
| PlayByPlayV3 | `play_by_play_v3` | Event per game, with running scores and source-grid shot coordinates |
| GameRotation | `game_rotations` | Player stint per game, with start and end seconds elapsed from tipoff |
| BoxScoreHustleV2 | `hustle_player_games`, `hustle_team_games` | Player and team per game when published |
| CommonPlayerInfo | `player_info` | Player in the collected season |
| LeagueDashPtDefend | `shot_defense` | Defender per season phase and shot category |

Use `data/wnba/stats/archive_game_ids/2026/games.parquet` to join official WNBA
game IDs to the existing event archive. The crosswalk uses the date, home and
away teams, and final score. The run report lists any unmatched archive games.
The NBA Stats `x_legacy` and `y_legacy` coordinates use the source grid.
Shot-defense rows are season aggregates for the six provider categories,
with defended and usual shooting percentages stored as fractions.

```sql
SELECT player_name, defense_category, d_fga, d_fg_pct, normal_fg_pct, pct_plusminus
FROM read_parquet('data/wnba/stats/shot_defense/2026/*.parquet')
WHERE season_type = 'Regular Season' AND defense_category = 'Overall'
ORDER BY d_fga DESC;
```
