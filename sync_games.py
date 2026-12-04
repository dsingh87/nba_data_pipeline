import argparse
from datetime import date, datetime, timedelta, timezone
import json
import re

from nba_api.stats.endpoints import ScoreboardV3

from download_game import EASTERN, NBA_DIR, download_game
from events import build_nba_game
from player_games import build_player_games
from play_by_play import collect_play_by_play, has_play_by_play
from stats_pipeline import (REQUEST_TIMEOUT, Collector, collect_stats, has_game_stats,
                            nba_season, positive_seconds)

RETRY_DAYS = 2


def fetch_scoreboard(game_date, run_dir, report, *, timeout=REQUEST_TIMEOUT):
    request = ScoreboardV3(game_date=game_date.isoformat(), league_id="00", get_request=False)
    payload, url = Collector("nba", nba_season(game_date), run_dir, timeout=timeout).fetch(request)
    observed_at = datetime.now(timezone.utc).isoformat()
    (run_dir / "scoreboard.json").write_bytes(payload)
    report["scoreboard_url"] = url
    report["scoreboard_observed_at_utc"] = observed_at

    board = json.loads(payload)["scoreboard"]
    games = board["games"]
    if board["gameDate"] != game_date.isoformat() or not isinstance(games, list):
        raise ValueError("Scoreboard date or games list did not match the request")

    ids = [game["gameId"] for game in games]
    if len(ids) != len(set(ids)) or any(re.fullmatch(r"[0-9]{10}", game_id) is None for game_id in ids):
        raise ValueError("The scoreboard returned duplicate or invalid game IDs")
    if any(game["gameStatus"] not in (1, 2, 3) for game in games):
        raise ValueError("The scoreboard returned an unknown game status")
    return games


def sync_game(game, game_date, data_dir, *, timeout=REQUEST_TIMEOUT):
    game_id = game["gameId"]
    result = {"game_id": game_id, "scoreboard_status": game.get("gameStatusText")}
    if game["gameStatus"] != 3:
        result["status"] = "pending"
        return result

    try:
        raw_dir = data_dir / "raw" / "box_scores"
        path, downloaded = download_game(game_id, raw_dir, game_date, timeout=timeout)
        result["raw_file"] = str(path.relative_to(data_dir))
        result["boxscore"] = "downloaded" if downloaded else "already_saved"
        updated, _, rows = build_player_games(raw_dir, data_dir / "player_games", game_id)
        result["status"] = "ready"
        result["parquet"] = "written" if updated else "current"
        result["rows_written"] = rows
    except Exception as error:
        result["status"] = "failed"
        result["error"] = f"{type(error).__name__}: {error}"

    if "raw_file" in result:
        try:
            events, downloaded = collect_play_by_play(path, data_dir, timeout=timeout)
        except Exception as error:
            result["play_by_play"] = "failed"
            result["play_by_play_error"] = f"{type(error).__name__}: {error}"
        else:
            result["play_by_play"] = "downloaded" if downloaded else "already_saved"
            result["play_by_play_events"] = events["events"]
            try:
                written, rows = build_nba_game(data_dir, path)
            except Exception as error:
                result["events_parquet"] = "failed"
                result["events_parquet_error"] = f"{type(error).__name__}: {error}"
            else:
                result["events_parquet"] = "written" if written else "current"
                result["event_rows_written"] = rows
    return result


def sync_date(game_date, data_dir=NBA_DIR, *, timeout=REQUEST_TIMEOUT):
    started_at = datetime.now(timezone.utc)
    run_id = started_at.strftime("%Y%m%dT%H%M%S%fZ")
    run_dir = data_dir / "sync_runs" / game_date.isoformat() / run_id
    run_dir.mkdir(parents=True)
    report = {
        "game_date_et": game_date.isoformat(),
        "started_at_utc": started_at.isoformat(),
        "scoreboard_game_count": None,
        "request_timeout_seconds": timeout,
        "games": [],
    }

    try:
        games = fetch_scoreboard(game_date, run_dir, report, timeout=timeout)
    except Exception as error:
        report["scoreboard_error"] = f"{type(error).__name__}: {error}"
    else:
        report["scoreboard_game_count"] = len(games)
        for game in games:
            report["games"].append(sync_game(game, game_date, data_dir, timeout=timeout))
        final_ids = [game["gameId"] for game in games if game["gameStatus"] == 3]
        if final_ids:
            try:
                report["league_stats"] = collect_stats(
                    "nba", nba_season(game_date), data_dir,
                    game_ids=final_ids, game_date=game_date.isoformat(), timeout=timeout,
                )
            except Exception as error:
                report["league_stats"] = {"status": "partial",
                                          "error": f"{type(error).__name__}: {error}"}

    results = report["games"]
    report["counts"] = {
        "downloaded": sum(game.get("boxscore") == "downloaded" for game in results),
        "already_saved": sum(game.get("boxscore") == "already_saved" for game in results),
        "parquet_written": sum(game.get("parquet") == "written" for game in results),
        "parquet_current": sum(game.get("parquet") == "current" for game in results),
        "rows_written": sum(game.get("rows_written", 0) for game in results),
        "pending": sum(game["status"] == "pending" for game in results),
        "failed": sum(game["status"] == "failed" for game in results),
        "play_by_play_downloaded": sum(game.get("play_by_play") == "downloaded" for game in results),
        "play_by_play_already_saved": sum(game.get("play_by_play") == "already_saved" for game in results),
        "play_by_play_failed": sum(game.get("play_by_play") == "failed" for game in results),
        "events_parquet_written": sum(game.get("events_parquet") == "written" for game in results),
        "events_parquet_current": sum(game.get("events_parquet") == "current" for game in results),
        "events_parquet_failed": sum(game.get("events_parquet") == "failed" for game in results),
        "event_rows_written": sum(game.get("event_rows_written", 0) for game in results),
    }
    counts = report["counts"]
    if "scoreboard_error" in report or any(
        counts[key] for key in ("failed", "play_by_play_failed", "events_parquet_failed")
    ):
        report["status"] = "failed"
    elif report["counts"]["pending"]:
        report["status"] = "pending"
    else:
        report["status"] = "complete"
    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()

    receipt = run_dir / "report.json"
    receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report, receipt


def date_is_complete(data_dir, game_date):
    day_dir = data_dir / "sync_runs" / game_date.isoformat()
    runs = sorted(path for path in day_dir.iterdir() if path.is_dir()) if day_dir.is_dir() else []
    if not runs:
        return False

    try:
        report = json.loads((runs[-1] / "report.json").read_text(encoding="utf-8"))
        games = report["games"]
        return (
            report["game_date_et"] == game_date.isoformat()
            and report["status"] == "complete"
            and len(games) == report["scoreboard_game_count"]
            and (not games or report.get("league_stats", {}).get("status") == "complete")
            and all(
                game["status"] == "ready"
                and (data_dir / "raw" / "box_scores" / f"boxscore_{game['game_id']}.json").is_file()
                and (data_dir / "player_games" / f"{game['game_id']}.parquet").is_file()
                and game.get("play_by_play") != "failed"
                and has_play_by_play(data_dir, game["game_id"])
                and game.get("events_parquet") != "failed"
                and (data_dir / "events" / f"{game['game_id']}.parquet").is_file()
                and has_game_stats(data_dir, nba_season(game_date), game["game_id"])
                for game in games
            )
        )
    except (OSError, ValueError, KeyError, TypeError):
        return False


def nightly_dates(data_dir, now):
    # NBA game dates follow the Eastern calendar, even on a Pacific-time Mac.
    target = now.astimezone(EASTERN).date() - timedelta(days=1)
    dates = [target]
    for days_ago in range(1, RETRY_DAYS + 1):
        earlier = target - timedelta(days=days_ago)
        if not date_is_complete(data_dir, earlier):
            dates.append(earlier)
    return dates


def print_report(report, receipt):
    print(f"{report['game_date_et']} ET box scores: {report['status']}")
    print(f"Games on scoreboard: {report['scoreboard_game_count']}")
    for label, count in report["counts"].items():
        print(f"{label.replace('_', ' ').capitalize()}: {count}")
    if "scoreboard_error" in report:
        print(report["scoreboard_error"])
    stats = report.get("league_stats")
    if stats:
        print(f"League Stats: {stats['status']}")
        print(stats.get("report") or stats.get("error"))
    for game in report["games"]:
        if game["status"] == "failed":
            print(f"{game['game_id']}: {game['error']}")
        if game.get("play_by_play") == "failed":
            print(f"{game['game_id']} play-by-play: {game['play_by_play_error']}")
        if game.get("events_parquet") == "failed":
            print(f"{game['game_id']} events Parquet: {game['events_parquet_error']}")
    print(f"Report: {receipt}")


def main():
    parser = argparse.ArgumentParser(description="Download and process final NBA games.")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("game_date", nargs="?", type=date.fromisoformat, help="NBA game date in YYYY-MM-DD")
    mode.add_argument("--nightly", action="store_true", help="Sync yesterday Eastern and retry recent gaps")
    parser.add_argument("--timeout", type=positive_seconds, default=REQUEST_TIMEOUT,
                        help="Per-request network timeout in seconds (default: %(default)s)")
    args = parser.parse_args()

    dates = nightly_dates(NBA_DIR, datetime.now(timezone.utc)) if args.nightly else [args.game_date]
    if args.nightly:
        print("NBA dates to check: " + ", ".join(day.isoformat() for day in dates), flush=True)

    statuses = []
    for day in dates:
        report, receipt = sync_date(day, timeout=args.timeout)
        print_report(report, receipt)
        statuses.append(report["status"])

    if "failed" in statuses:
        return 1
    return 2 if "pending" in statuses else 0


if __name__ == "__main__":
    raise SystemExit(main())
