import argparse
from datetime import datetime
from fcntl import LOCK_EX, flock
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from nba_api.live.nba.endpoints.boxscore import BoxScore

NBA_DIR = Path(__file__).resolve().parent / "data" / "nba"
RAW_DIR = NBA_DIR / "raw" / "box_scores"
EASTERN = ZoneInfo("America/New_York")


def check_boxscore(response, game_id, game_date=None):
    game = json.loads(response)["game"]

    # The NBA feed uses status 3 for a final game.
    if game["gameId"] != game_id or game["gameStatus"] != 3:
        raise ValueError(f"Expected a final box score for game {game_id}")
    if game_date is not None:
        tipoff = datetime.fromisoformat(game["gameTimeUTC"])
        if tipoff.tzinfo is None or tipoff.astimezone(EASTERN).date() != game_date:
            raise ValueError(f"Game {game_id} falls outside {game_date} Eastern")


def download_game(game_id, raw_dir=RAW_DIR, game_date=None, *, timeout=15):
    if re.fullmatch(r"[0-9]{10}", game_id) is None:
        raise ValueError("Enter a 10-digit NBA game ID, including the leading zeros")

    raw_dir.mkdir(parents=True, exist_ok=True)
    output = raw_dir / f"boxscore_{game_id}.json"

    # Serialize writes so overlapping runs reuse the first complete capture.
    with (raw_dir / ".download.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if output.exists():
            try:
                check_boxscore(output.read_text(encoding="utf-8"), game_id, game_date)
            except (OSError, ValueError, KeyError, TypeError) as error:
                raise ValueError(f"Could not validate saved capture {output}: {error}") from error
            return output, False

        response = BoxScore(game_id=game_id, timeout=timeout).get_response()
        check_boxscore(response, game_id, game_date)
        with TemporaryDirectory(dir=raw_dir, prefix=".boxscore-") as temp_dir:
            staging_file = Path(temp_dir) / output.name
            staging_file.write_text(response, encoding="utf-8")
            staging_file.replace(output)

    return output, True


def main():
    parser = argparse.ArgumentParser(description="Save the NBA box score for one completed game.")
    parser.add_argument("game_id", nargs="?", default="0022500244")
    args = parser.parse_args()
    if re.fullmatch(r"[0-9]{10}", args.game_id) is None:
        parser.error("Enter a 10-digit NBA game ID, including the leading zeros")

    output, downloaded = download_game(args.game_id)
    print(f"{'Saved' if downloaded else 'Already saved'} {output}")


if __name__ == "__main__":
    main()
