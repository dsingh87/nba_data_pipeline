import argparse
import hashlib
import json
from datetime import datetime
from decimal import Decimal
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from download_game import NBA_DIR, RAW_DIR
from wnba_box_scores import WNBA_DIR

TABLE_DIR = NBA_DIR / "player_games"
TRANSFORM_VERSION = "1"
WNBA_TRANSFORM_VERSION = "wnba-1"
WNBA_TEAM_CODES = {"GS": "GSV", "LA": "LAS", "LV": "LVA", "NY": "NYL",
                   "WSH": "WAS", "JPN": "JNT", "NIGER": "NGR"}
PLAYER_SCHEMA = """
    game_id VARCHAR, game_date_et DATE, tipoff_utc TIMESTAMPTZ,
    team VARCHAR, opponent VARCHAR, player_id BIGINT, player_name VARCHAR,
    roster_status VARCHAR, starter BOOLEAN, played BOOLEAN, minutes_raw VARCHAR,
    minutes_seconds DECIMAL(12,3), source_file VARCHAR
"""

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


def already_built(db, output, source_hash, version=TRANSFORM_VERSION):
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
        and metadata.get("transform_version") == version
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
    return publish_game(db, raw_file, output, source_hash, TRANSFORM_VERSION)


def publish_game(db, raw_file, output, source_hash, version):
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
        """, [str(staging_file), source_hash, version])
        if file_sha256(raw_file) != source_hash:
            raise ValueError(f"{raw_file.name} changed during the build. Run it again.")
        staging_file.replace(output)

    return rows


def wnba_minutes(value):
    if value is None or value in ("", "--"):
        return None
    if re.fullmatch(r"[0-9]+", str(value)):
        return Decimal(value) * 60
    match = re.fullmatch(r"([0-9]+):([0-5][0-9](?:\.[0-9]{1,3})?)", str(value))
    if not match:
        raise ValueError(f"Invalid WNBA minutes: {value}")
    return Decimal(match[1]) * 60 + Decimal(match[2])


def wnba_rows(box, game_id, source_file):
    competition, = box["header"]["competitions"]
    competitors = {team["homeAway"]: team for team in competition["competitors"]}
    if (box["game_id"] != game_id or box["league"] != "WNBA"
            or set(competitors) != {"home", "away"} or not competition["status"]["type"]["completed"]):
        raise ValueError(f"Expected one final WNBA game in {source_file}")
    tipoff = datetime.fromisoformat(competition["date"])
    if tipoff.tzinfo is None:
        raise ValueError(f"Missing tipoff timezone in {source_file}")
    teams = {side: WNBA_TEAM_CODES.get(t["team"]["abbreviation"], t["team"]["abbreviation"])
             for side, t in competitors.items()}
    stats = box["boxscore"]
    if box["source"] == "ESPN":
        espn_players = {t["team"]["id"]: t["statistics"] for t in stats["players"]}
    elif box["source"] != "WNBA":
        raise ValueError(f"Unknown WNBA box-score source in {source_file}")
    for side, other in (("home", "away"), ("away", "home")):
        prefix = (game_id, box["game_date_et"], tipoff, teams[side], teams[other])
        if box["source"] == "ESPN":
            group, = espn_players[competitors[side]["team"]["id"]]
            minutes_column = group["keys"].index("minutes")
            for p in group["athletes"]:
                identity = p["athlete"]
                raw = p["stats"][minutes_column] if p["stats"] else None
                seconds = wnba_minutes(raw)
                played = False if p["didNotPlay"] else (True if seconds is not None else None)
                reason = (p.get("reason") or "").casefold()
                status = ("ACTIVE" if played or "coach's decision" in reason else
                          "INACTIVE" if "inactive" in reason else None)
                yield (*prefix, int(identity["id"]), identity["displayName"], status,
                       p["starter"], played, raw, seconds if played else None, source_file)
        else:
            for p in stats[f"{side}Team"]["players"]:
                raw = p["statistics"].get("minutes")
                seconds = wnba_minutes(raw)
                reason = p.get("comment") or ""
                played = True if seconds is not None else (False if reason else None)
                status = ("ACTIVE" if played or reason.startswith("DNP") else
                          "INACTIVE" if reason.startswith(("DND", "NWT")) else None)
                name = " ".join(part for part in (p.get("firstName"), p.get("familyName")) if part)
                yield (*prefix, int(p["personId"]), name, status, bool(p["position"]), played,
                       raw, seconds if played else None, source_file)


def write_wnba_game(db, raw_file, game_id, output, source_hash):
    rows = list(wnba_rows(json.loads(raw_file.read_bytes()), game_id, raw_file.name))
    db.execute(f"CREATE OR REPLACE TEMP TABLE player_games ({PLAYER_SCHEMA})")
    if not rows or len({row[3] for row in rows}) != 2:
        raise ValueError(f"Expected two WNBA rosters in {raw_file.name}")
    db.executemany("INSERT INTO player_games VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return publish_game(db, raw_file, output, source_hash, WNBA_TRANSFORM_VERSION)


def build_player_games(raw_dir, output_dir, game_id=None, *, league="nba"):
    id_pattern = r"[0-9]{10}" if league == "nba" else r"[0-9]{9,10}"
    version = TRANSFORM_VERSION if league == "nba" else WNBA_TRANSFORM_VERSION
    build = write_game if league == "nba" else write_wnba_game
    if game_id is None:
        files = sorted(raw_dir.glob("boxscore_*.json"))
        if not files:
            raise ValueError(f"No box score JSON files found in {raw_dir}")
    else:
        if re.fullmatch(id_pattern, game_id) is None:
            raise ValueError(f"Enter a valid {league.upper()} game ID, including leading zeros")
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
            if re.fullmatch(id_pattern, file_game_id) is None:
                raise ValueError(f"Invalid game ID in {raw_file.name}")
            output = output_dir / f"{file_game_id}.parquet"
            source_hash = file_sha256(raw_file)
            if already_built(db, output, source_hash, version):
                skipped += 1
                continue
            row_count += build(db, raw_file, file_game_id, output, source_hash)
            updated += 1

    return updated, skipped, row_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build player-game Parquet from saved box scores.")
    parser.add_argument("game_id", nargs="?", help="Optional game ID to process by itself")
    parser.add_argument("--league", choices=("nba", "wnba"), default="nba")
    args = parser.parse_args()
    directory = NBA_DIR if args.league == "nba" else WNBA_DIR
    updated, skipped, rows = build_player_games(directory / "raw" / "box_scores",
                                              directory / "player_games", args.game_id,
                                              league=args.league)
    print(f"Game files updated: {updated}. Player rows written: {rows}. Games already current: {skipped}.")
