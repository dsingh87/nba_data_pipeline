"""Export individual WNBA box-score JSON files from a saved season archive."""

import argparse
from fcntl import LOCK_EX, flock
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

WNBA_DIR = Path(__file__).resolve().parent / "data" / "wnba"


def verify_box_score(game, expected_score):
    competition = game["header"]["competitions"][0]
    competitors = competition["competitors"]
    final_score = {team["homeAway"]: int(team["score"]) for team in competitors}
    if (
        game["header"]["id"] != game["game_id"]
        or not competition["status"]["type"]["completed"]
        or final_score != expected_score
        or len(competitors) != 2
        or set(final_score) != {"home", "away"}
    ):
        raise ValueError("The final game header does not match the archive manifest")

    box = game["boxscore"]
    if game["source"] == "ESPN":
        team_scores = {team["team"]["id"]: int(team["score"]) for team in competitors}
        if any(
            len(box[group]) != 2 or {team["team"]["id"] for team in box[group]} != set(team_scores)
            for group in ("teams", "players")
        ):
            raise ValueError("Expected team and player stats for both teams")
        for team in box["players"]:
            group, = team["statistics"]
            points = int(group["totals"][group["keys"].index("points")])
            if not group["athletes"] or points != team_scores[team["team"]["id"]]:
                raise ValueError("Player stats are missing or the team total does not match the final score")
    elif game["source"] == "WNBA":
        for side, score in final_score.items():
            team = box[f"{side}Team"]
            if not team["players"] or int(team["score"]) != score or int(team["statistics"]["points"]) != score:
                raise ValueError("Player stats are missing or the team total does not match the final score")
    else:
        raise ValueError(f"Unknown box-score source: {game['source']}")


def read_box_score(league_dir, archive, season, entry):
    game_id = entry["game_id"]
    if re.fullmatch(r"[0-9]+", game_id) is None:
        raise ValueError(f"Invalid game ID: {game_id}")
    source = archive / "games" / f"{game_id}.json.gz"
    if source.relative_to(archive).as_posix() != entry["path"]:
        raise ValueError("Unexpected game path in the archive manifest")
    compressed = source.read_bytes()
    if sha256(compressed).hexdigest() != entry["sha256"]:
        raise ValueError("Game file does not match its archive checksum")

    game = json.loads(gzip.decompress(compressed))
    if (
        (game["league"], game["season"], game["game_id"]) != ("WNBA", season, game_id)
        or game["source"] != entry["source"]
        or game["game_date_et"] != entry["date_et"]
        or game["season_phase"] != entry["season_phase"]
    ):
        raise ValueError("Game details do not match the archive manifest")
    verify_box_score(game, entry["final_score"])

    return {
        "league": "WNBA",
        "season": season,
        "season_phase": game["season_phase"],
        "game_id": game_id,
        "game_date_et": game["game_date_et"],
        "source": game["source"],
        "source_game_id": game.get("wnba_game_id", game_id),
        "source_url": game["source_url"],
        "retrieved_at_utc": game["retrieved_at_utc"],
        "source_archive_file": source.relative_to(league_dir).as_posix(),
        "header": game["header"],
        "boxscore": game["boxscore"],
    }


def export_box_scores(league_dir, season):
    archive = league_dir / "raw" / "play_by_play" / str(season)
    manifest = json.loads((archive / "manifest.json").read_bytes())
    entries = manifest["games"]
    if (
        (manifest["league"], manifest["season"]) != ("WNBA", season)
        or not entries
        or len(entries) != manifest["coverage"]["games"]
        or len(entries) != len({entry["game_id"] for entry in entries})
    ):
        raise ValueError("Expected one manifest entry per archived WNBA game")

    output = league_dir / "raw" / "box_scores"
    output.mkdir(parents=True, exist_ok=True)
    written = 0
    with (output.parent / ".wnba-box-scores.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        with TemporaryDirectory(dir=output, prefix=".box-scores-") as staging_dir:
            staging = Path(staging_dir)
            for entry in entries:
                game_id = entry["game_id"]
                try:
                    box_score = read_box_score(league_dir, archive, season, entry)
                    target = output / f"boxscore_{game_id}.json"
                    if target.exists():
                        if json.loads(target.read_bytes()) != box_score:
                            raise ValueError(f"Existing file differs from the archive: {target}")
                        continue
                    (staging / target.name).write_text(
                        json.dumps(box_score, ensure_ascii=False, separators=(",", ":")) + "\n",
                        encoding="utf-8",
                    )
                except (KeyError, TypeError, ValueError, OSError) as error:
                    raise ValueError(f"Could not export WNBA game {game_id}: {error}") from error

            # Publish only after every source and existing output has been checked.
            for staged_file in staging.iterdir():
                staged_file.replace(output / staged_file.name)
                written += 1
    return written, len(entries) - written


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("season", type=int, help="Year of a downloaded WNBA season, such as 2026")
    args = parser.parse_args()
    try:
        written, current = export_box_scores(WNBA_DIR, args.season)
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print(f"WNBA box scores written: {written}. Already saved: {current}.")


if __name__ == "__main__":
    main()
