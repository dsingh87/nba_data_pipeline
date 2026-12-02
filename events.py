"""Build game-by-game Parquet tables from locally saved play-by-play."""

import argparse
from datetime import datetime
from decimal import Decimal
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import duckdb

DATA_DIR = Path(__file__).resolve().parent / "data"
EASTERN = ZoneInfo("America/New_York")
TRANSFORM_VERSION = "1"
ISO_CLOCK = re.compile(r"PT(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+(?:\.\d+)?)S)?")
DISPLAY_CLOCK = re.compile(r"(?:(?P<minutes>\d+):)?(?P<seconds>\d+(?:\.\d+)?)")

EVENT_COLUMNS = """
{
    game_id: 'VARCHAR', game_date_et: 'DATE', event_id: 'VARCHAR',
    event_sequence: 'INTEGER', period: 'INTEGER', clock: 'VARCHAR',
    clock_seconds: 'DECIMAL(12,3)', event_type: 'VARCHAR', event_subtype: 'VARCHAR',
    team_id: 'VARCHAR', player_id: 'VARCHAR', description: 'VARCHAR',
    home_score: 'INTEGER', away_score: 'INTEGER', is_field_goal: 'BOOLEAN',
    shot_value: 'SMALLINT', shot_made: 'BOOLEAN', x: 'DOUBLE', y: 'DOUBLE',
    coordinate_system: 'VARCHAR', source: 'VARCHAR', source_game_id: 'VARCHAR',
    source_file: 'VARCHAR', source_event: 'JSON'
}
"""


def clock_seconds(clock):
    if clock is None:
        return None
    match = ISO_CLOCK.fullmatch(clock) or DISPLAY_CLOCK.fullmatch(clock)
    if match is None or not any(match.groups()):
        raise ValueError(f"Unrecognized game clock: {clock!r}")
    minutes = int(match["minutes"] or 0)
    return str(minutes * 60 + Decimal(match["seconds"] or 0))


def event_columns(action, source):
    if source == "ESPN":
        event_type = action["type"]["text"]
        is_shot = action.get("shootingPlay") is True and not event_type.casefold().startswith("free throw")
        participants = action.get("participants") or []
        player_id = participants[0]["athlete"]["id"] if participants else None
        coordinates = action.get("coordinate") or {}
        return {
            "event_id": str(action["id"]),
            "period": action["period"]["number"],
            "clock": (action.get("clock") or {}).get("displayValue"),
            "event_type": event_type,
            "event_subtype": None,
            "team_id": (action.get("team") or {}).get("id"),
            "player_id": player_id,
            "description": action.get("text"),
            "home_score": action.get("homeScore"),
            "away_score": action.get("awayScore"),
            "is_field_goal": is_shot,
            "shot_value": action.get("pointsAttempted") if is_shot else None,
            "shot_made": action.get("scoringPlay") if is_shot else None,
            "x": coordinates.get("x") if is_shot else None,
            "y": coordinates.get("y") if is_shot else None,
            "coordinate_system": "espn_xy" if is_shot else None,
        }

    is_shot = action["isFieldGoal"] == 1
    shot_result = action.get("shotResult") if is_shot else None
    shot_value = action.get("shotValue") if source == "WNBA" else {"2pt": 2, "3pt": 3}.get(action["actionType"])
    x_key, y_key = ("xLegacy", "yLegacy") if source == "WNBA" else ("x", "y")
    return {
        "event_id": str(action["actionId" if source == "WNBA" else "actionNumber"]),
        "period": action["period"],
        "clock": action.get("clock"),
        "event_type": action["actionType"],
        "event_subtype": action.get("subType") or None,
        "team_id": str(action["teamId"]) if action.get("teamId") else None,
        "player_id": str(action["personId"]) if action.get("personId") else None,
        "description": action.get("description"),
        "home_score": action.get("scoreHome") or None,
        "away_score": action.get("scoreAway") or None,
        "is_field_goal": is_shot,
        "shot_value": shot_value if is_shot else None,
        "shot_made": shot_result == "Made" if shot_result in {"Made", "Missed"} else None,
        "x": action.get(x_key) if is_shot else None,
        "y": action.get(y_key) if is_shot else None,
        "coordinate_system": ("wnba_legacy_xy" if source == "WNBA" else "nba_xy") if is_shot else None,
    }


def is_current(db, output, source_hash):
    if not output.is_file():
        return False
    try:
        metadata = dict(db.execute("""
            SELECT decode(key), decode(value) FROM parquet_kv_metadata(?)
        """, [str(output)]).fetchall())
    except duckdb.Error:
        return False
    return metadata.get("source_sha256") == source_hash and metadata.get("transform_version") == TRANSFORM_VERSION


def build_game(db, league_dir, source_file, box_file=None):
    compressed = source_file.read_bytes()
    payload = json.loads(gzip.decompress(compressed))
    if box_file is not None:
        box_bytes = box_file.read_bytes()
        box = json.loads(box_bytes)["game"]
        game = payload["game"]
        game_id = source_file.parent.name
        if game["gameId"] != game_id or box["gameId"] != game_id or box["gameStatus"] != 3:
            raise ValueError(f"Expected a matched final game for {game_id}")
        game_date = datetime.fromisoformat(box["gameTimeUTC"]).astimezone(EASTERN).date().isoformat()
        source, source_game_id, actions = "NBA", game_id, game["actions"]
        source_hash = sha256(compressed + box_bytes).hexdigest()
    else:
        game_id = source_file.name.removesuffix(".json.gz")
        source = payload["source"]
        if payload["league"] != "WNBA" or payload["game_id"] != game_id or source not in {"ESPN", "WNBA"}:
            raise ValueError(f"Expected a WNBA game for {game_id}")
        game_date, actions = payload["game_date_et"], payload["plays"]
        source_game_id = payload.get("wnba_game_id", game_id)
        source_hash = sha256(compressed).hexdigest()
    if not isinstance(actions, list) or not actions:
        raise ValueError(f"No play-by-play events for {game_id}")

    output = league_dir / "events" / f"{game_id}.parquet"
    if is_current(db, output, source_hash):
        return False, 0
    output.parent.mkdir(parents=True, exist_ok=True)
    common = {
        "game_id": game_id, "game_date_et": game_date, "source": source,
        "source_game_id": source_game_id, "source_file": str(source_file.relative_to(league_dir)),
    }

    with TemporaryDirectory(dir=output.parent, prefix=".events-") as temp_dir:
        staging = Path(temp_dir)
        input_file = staging / "events.jsonl"
        with input_file.open("w", encoding="utf-8") as stream:
            for sequence, action in enumerate(actions, start=1):
                row = event_columns(action, source)
                row["clock_seconds"] = clock_seconds(row["clock"])
                row["event_sequence"] = sequence
                row["source_event"] = action
                stream.write(json.dumps(row | common, ensure_ascii=False, separators=(",", ":")) + "\n")

        output_file = staging / output.name
        db.execute(f"""
            COPY (
                SELECT * FROM read_json(?, format = 'newline_delimited', columns = {EVENT_COLUMNS})
            ) TO ? (
                FORMAT PARQUET, COMPRESSION ZSTD,
                KV_METADATA {{source_sha256: ?, transform_version: ?}}
            )
        """, [str(input_file), str(output_file), source_hash, TRANSFORM_VERSION])
        counts = db.execute("""
            SELECT count(*), count(DISTINCT event_id), count(DISTINCT event_sequence)
            FROM read_parquet(?)
        """, [str(output_file)]).fetchone()
        if counts != (len(actions),) * 3:
            raise ValueError(f"Event count or event IDs disagree for {game_id}")
        if source_file.read_bytes() != compressed or (box_file is not None and box_file.read_bytes() != box_bytes):
            raise ValueError(f"Source files changed during the build for {game_id}. Run it again.")
        output_file.replace(output)
    return True, len(actions)


def build_nba_game(league_dir, box_file):
    game_id = box_file.stem.removeprefix("boxscore_")
    source = league_dir / "raw" / "play_by_play" / game_id / "events.json.gz"
    with duckdb.connect() as db:
        return build_game(db, league_dir, source, box_file)


def build_saved_events(league_dir, league):
    play_by_play = league_dir / "raw" / "play_by_play"
    if league == "nba":
        files = sorted(play_by_play.glob("*/events.json.gz"))
    else:
        files = sorted(play_by_play.glob("*/games/*.json.gz"))
    if not files:
        raise ValueError(f"No saved play-by-play found in {play_by_play}")

    updated = rows = 0
    with duckdb.connect() as db:
        for source in files:
            box_file = league_dir / "raw" / "box_scores" / f"boxscore_{source.parent.name}.json" if league == "nba" else None
            written, count = build_game(db, league_dir, source, box_file)
            updated += written
            rows += count
    return updated, len(files) - updated, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("league", choices=("nba", "wnba"))
    args = parser.parse_args()
    updated, current, rows = build_saved_events(DATA_DIR / args.league, args.league)
    print(f"{args.league.upper()} files updated: {updated}. Already current: {current}. Event rows written: {rows}.")


if __name__ == "__main__":
    main()
