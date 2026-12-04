"""Collect final NBA play-by-play for games with a saved box score."""

import argparse
from datetime import datetime, timezone
from fcntl import LOCK_EX, flock
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import time

from nba_api.live.nba.endpoints.playbyplay import PlayByPlay

from download_game import NBA_DIR

DATA_NAME = "events.json.gz"
RECEIPT_NAME = "receipt.json"


def has_play_by_play(data_dir, game_id):
    path = data_dir / "raw" / "play_by_play" / game_id
    return (path / DATA_NAME).is_file() and (path / RECEIPT_NAME).is_file()


def verify_events(payload, game_id, box):
    game = json.loads(payload)["game"]
    actions = game["actions"]
    if game["gameId"] != game_id or not isinstance(actions, list) or not actions:
        raise ValueError(f"Missing actions or mismatched game ID for {game_id}")

    final_period = int(box["period"])
    # Corrections to earlier periods can appear after the game-end event.
    endings = [
        action for action in actions
        if int(action["period"]) == final_period
        and re.fullmatch(r"PT(?:0+M)?0+(?:\.0+)?S", action["clock"])
        and (action["actionType"], action.get("subType")) in {
            ("game", "end"), ("period", "end")
        }
    ]
    if final_period < 4 or not endings:
        raise ValueError(f"Play-by-play for {game_id} does not reach the end of the final period")
    last = max(endings, key=lambda action: (action["actionType"] == "game", int(action["orderNumber"])))
    for side in ("Home", "Away"):
        if int(last[f"score{side}"]) != int(box[f"{side.lower()}Team"]["score"]):
            raise ValueError(f"Play-by-play final score disagrees with the box score for {game_id}")
    return len(actions)


def collect_play_by_play(box_file, data_dir=NBA_DIR, *, timeout=15):
    match = re.fullmatch(r"boxscore_([0-9]{10})\.json", box_file.name)
    if match is None:
        raise ValueError(f"Unexpected box score filename {box_file.name}")
    game_id = match.group(1)
    box_bytes = box_file.read_bytes()
    box = json.loads(box_bytes)["game"]
    if box["gameId"] != game_id or box["gameStatus"] != 3:
        raise ValueError(f"Expected a final box score for {game_id}")

    event_dir = data_dir / "raw" / "play_by_play"
    event_dir.mkdir(parents=True, exist_ok=True)
    target = event_dir / game_id
    with (event_dir / ".download.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if target.exists():
            saved = json.loads((target / RECEIPT_NAME).read_text(encoding="utf-8"))
            payload = gzip.decompress((target / DATA_NAME).read_bytes())
            if saved["game_id"] != game_id or sha256(payload).hexdigest() != saved["sha256"]:
                raise ValueError(f"Saved play-by-play hash or game ID mismatch for {game_id}")
            event_count = verify_events(payload, game_id, box)
            if event_count != saved["events"]:
                raise ValueError(f"Saved play-by-play event count mismatch for {game_id}")
            return saved, False

        response = PlayByPlay(game_id=game_id, timeout=timeout)
        observed_at = datetime.now(timezone.utc).isoformat()
        payload = response.get_response().encode("utf-8")
        events = verify_events(payload, game_id, box)
        compressed = gzip.compress(payload, compresslevel=6, mtime=0)
        receipt = {
            "game_id": game_id,
            "source_url": response.get_request_url(),
            "observed_at_utc": observed_at,
            "events": events,
            "sha256": sha256(payload).hexdigest(),
            "box_score_sha256": sha256(box_bytes).hexdigest(),
            "bytes": len(payload),
            "compressed_bytes": len(compressed),
        }
        # Publish the data and its receipt together.
        with TemporaryDirectory(dir=event_dir, prefix=".incoming-") as temp:
            staging = Path(temp) / game_id
            staging.mkdir()
            (staging / DATA_NAME).write_bytes(compressed)
            (staging / RECEIPT_NAME).write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
            staging.rename(target)
    return receipt, True


def backfill(season, data_dir=NBA_DIR):
    started_at = datetime.now(timezone.utc)
    pattern = f"boxscore_002{season % 100:02d}*.json"
    box_files = sorted((data_dir / "raw" / "box_scores").glob(pattern))
    if not box_files:
        raise ValueError(f"No saved regular-season box scores for {season}-{(season + 1) % 100:02d}")

    results = []
    for index, box_file in enumerate(box_files, 1):
        game_id = box_file.stem.removeprefix("boxscore_")
        try:
            if not has_play_by_play(data_dir, game_id):
                time.sleep(0.25)
            receipt, downloaded = collect_play_by_play(box_file, data_dir)
        except Exception as error:
            results.append({
                "game_id": game_id, "status": "failed", "error": f"{type(error).__name__}: {error}",
            })
            print(f"{game_id}: {results[-1]['error']}", flush=True)
        else:
            results.append({"status": "downloaded" if downloaded else "already_saved", **receipt})
        if index % 50 == 0 or index == len(box_files):
            print(f"Checked {index} of {len(box_files)} saved games.", flush=True)

    counts = {
        status: sum(game["status"] == status for game in results)
        for status in ("downloaded", "already_saved", "failed")
    }
    run_dir = data_dir / "sync_runs"
    run_dir.mkdir(parents=True, exist_ok=True)
    report = run_dir / f"play-by-play-{season}-{started_at:%Y%m%dT%H%M%S%fZ}.json"
    report.write_text(json.dumps({
        "season_start_year": season, "started_at_utc": started_at.isoformat(),
        "finished_at_utc": datetime.now(timezone.utc).isoformat(), "counts": counts, "games": results,
    }, indent=2) + "\n", encoding="utf-8")
    print(f"Play-by-play: {counts['downloaded']} downloaded, {counts['already_saved']} reused, {counts['failed']} failed.")
    print(f"Report: {report}")
    return 1 if counts["failed"] else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", required=True, type=int, help="Regular-season starting year, such as 2026")
    args = parser.parse_args()
    return backfill(args.season)


if __name__ == "__main__":
    raise SystemExit(main())
