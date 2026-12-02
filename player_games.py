import argparse
import hashlib
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

DATA_DIR = Path(__file__).resolve().parent / "data"
TABLE_DIR = DATA_DIR / "player_games"
TRANSFORM_VERSION = "1"

PLAYER_ROWS = r"""
CREATE OR REPLACE TABLE player_games AS
WITH teams AS (
    SELECT game.gameId AS game_id,
           game.gameTimeUTC::TIMESTAMPTZ AS tipoff_utc,
           game.homeTeam.teamId AS home_team_id,
           game.homeTeam.teamTricode AS home_team,
           game.awayTeam.teamTricode AS away_team,
           unnest([game.homeTeam, game.awayTeam]) AS team,
           regexp_extract(filename, '[^/]+$') AS source_file
    FROM boxscores
)
SELECT game_id,
       timezone('America/New_York', tipoff_utc)::DATE AS game_date_et,
       tipoff_utc,
       team.teamTricode AS team,
       CASE WHEN team.teamId = home_team_id THEN away_team ELSE home_team END AS opponent,
       player.personId AS player_id,
       player.name AS player_name,
       player.status AS roster_status,
       CASE player.starter WHEN '1' THEN TRUE WHEN '0' THEN FALSE END AS starter,
       CASE player.played WHEN '1' THEN TRUE WHEN '0' THEN FALSE END AS played,
       player.statistics.minutes AS minutes_raw,
       CASE WHEN player.played = '1' THEN duration_seconds(player.statistics.minutes)
       END AS minutes_seconds,
       source_file
FROM teams
CROSS JOIN UNNEST(team.players) AS roster(player)
"""


DURATION_SECONDS = r"""
CREATE MACRO duration_seconds(value) AS (
    CASE WHEN value <> 'PT' AND regexp_full_match(
        value, 'PT([0-9]+H)?([0-9]+M)?([0-9]+(\.[0-9]{1,3})?S)?'
    ) THEN (
        3600 * coalesce(try_cast(regexp_extract(value, '([0-9]+)H', 1) AS INTEGER), 0)
        + 60 * coalesce(try_cast(regexp_extract(value, '([0-9]+)M', 1) AS INTEGER), 0)
        + coalesce(try_cast(regexp_extract(value, '([0-9]+(?:\.[0-9]{1,3})?)S', 1)
                            AS DECIMAL(12, 3)), 0)
    )::DECIMAL(12, 3) END
)
"""


def file_sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def already_built(db, output, source_hash):
    if not output.is_file():
        return False

    try:
        metadata = dict(db.execute("""
            SELECT decode(key), decode(value)
            FROM parquet_kv_metadata(?)
        """, [str(output)]).fetchall())
    except duckdb.Error:
        return False
    return (
        metadata.get("source_sha256") == source_hash
        and metadata.get("transform_version") == TRANSFORM_VERSION
    )


def write_game(db, raw_file, game_id, output, source_hash):
    db.execute("""
        CREATE OR REPLACE TABLE boxscores AS
        SELECT game, filename
        FROM read_json_auto(?, filename = true)
    """, [str(raw_file)])

    valid_game = db.execute("""
        SELECT count(*) = 1 AND count(*) FILTER (
            WHERE game.gameStatus = 3
              AND game.gameId = ?
              AND game.gameTimeUTC IS NOT NULL
              AND len(game.homeTeam.players) > 0
              AND len(game.awayTeam.players) > 0
        ) = 1
        FROM boxscores
    """, [game_id]).fetchone()[0]
    if not valid_game:
        raise ValueError(f"Expected one final game with two rosters in {raw_file.name}")

    db.execute(PLAYER_ROWS)
    rows, unique_keys, invalid_rows = db.execute("""
        SELECT count(*), count(DISTINCT (game_id, player_id)),
               count(*) FILTER (
                   WHERE player_id IS NULL OR team IS NULL OR opponent IS NULL
                      OR (played IS TRUE AND minutes_seconds IS NULL)
               )
        FROM player_games
    """).fetchone()
    if rows != unique_keys:
        raise ValueError(f"Duplicate game and player IDs in {raw_file.name}")
    if invalid_rows:
        raise ValueError(f"Missing IDs, teams, or played minutes in {raw_file.name}")

    # Replace only this game's file once the new copy is complete.
    with TemporaryDirectory(dir=output.parent, prefix=".player-games-") as temp_dir:
        staging_file = Path(temp_dir) / output.name
        db.execute("""
            COPY player_games TO ? (
                FORMAT PARQUET, COMPRESSION ZSTD,
                KV_METADATA {source_sha256: ?, transform_version: ?}
            )
        """, [str(staging_file), source_hash, TRANSFORM_VERSION])
        if file_sha256(raw_file) != source_hash:
            raise ValueError(f"{raw_file.name} changed during the build. Run it again.")
        staging_file.replace(output)

    return rows


def build_player_games(raw_dir, output_dir, game_id=None):
    if game_id is None:
        files = sorted(raw_dir.glob("boxscore_*.json"))
        if not files:
            raise ValueError(f"No box score JSON files found in {raw_dir}")
    else:
        if re.fullmatch(r"[0-9]{10}", game_id) is None:
            raise ValueError("Enter a 10-digit NBA game ID, including the leading zeros")
        raw_file = raw_dir / f"boxscore_{game_id}.json"
        if not raw_file.is_file():
            raise ValueError(f"Download the box score for {game_id} first")
        files = [raw_file]

    output_dir.mkdir(parents=True, exist_ok=True)
    updated = skipped = row_count = 0
    with duckdb.connect() as db:
        db.execute(DURATION_SECONDS)
        for raw_file in files:
            file_game_id = raw_file.stem.removeprefix("boxscore_")
            if re.fullmatch(r"[0-9]{10}", file_game_id) is None:
                raise ValueError(f"Invalid game ID in {raw_file.name}")
            output = output_dir / f"{file_game_id}.parquet"
            source_hash = file_sha256(raw_file)
            if already_built(db, output, source_hash):
                skipped += 1
                continue
            row_count += write_game(db, raw_file, file_game_id, output, source_hash)
            updated += 1

    return updated, skipped, row_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Add saved NBA games to the player table.")
    parser.add_argument("game_id", nargs="?", help="Optional game ID to process by itself")
    args = parser.parse_args()
    updated, skipped, rows = build_player_games(DATA_DIR / "raw", TABLE_DIR, args.game_id)
    print(f"Game files updated: {updated}. Player rows written: {rows}. Games already current: {skipped}.")
