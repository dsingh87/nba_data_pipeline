"""Collect official league Stats JSON and Parquet for NBA and WNBA."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from fcntl import LOCK_EX, flock
import gzip
from hashlib import sha256
import json
import math
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from threading import Lock, local
import time

import duckdb
import requests
from nba_api.stats import endpoints as api
from nba_api.stats.library.http import NBAStatsHTTP
from nba_api.stats.library.parameters import DefenseCategory

from stats_tables import STATS_COLUMNS, check_keys, normalize

DATA_DIR = Path(__file__).resolve().parent / "data"
LEAGUES = {"nba": ("00", "nba.com"), "wnba": ("10", "wnba.com")}
SEASON_TYPES = {
    "1": "Pre Season", "2": "Regular Season", "3": "All Star", "4": "Playoffs",
    "5": "PlayIn", "6": "Commissioners Cup",
}
DEFENSE = (DefenseCategory.overall, DefenseCategory.twos, DefenseCategory.threes,
           DefenseCategory.less_than_6ft, DefenseCategory.less_than_10ft,
           DefenseCategory.greater_than_15ft)
TRANSFORM = "1"
REQUEST_TIMEOUT = 8.0
WORKERS = 6


def slug(value):
    return re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")


def atomic_write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent, prefix=".incoming-") as temporary:
        staging = Path(temporary) / path.name
        staging.write_bytes(data)
        staging.replace(path)


def write_json(path, document):
    atomic_write(path, (json.dumps(document, indent=2) + "\n").encode())


def parquet_version(output):
    return "2" if output.parent.parent.name in STATS_COLUMNS else TRANSFORM


def current_parquet(output, source_hash, context_hash=""):
    if not output.is_file():
        return False
    try:
        with duckdb.connect(config={"threads": 1}) as db:
            metadata = dict(db.execute("""
                SELECT decode(key), decode(value) FROM parquet_kv_metadata(?)
            """, [str(output)]).fetchall())
    except duckdb.Error:
        return False
    return (metadata.get("source_sha256"), metadata.get("transform_version"),
            metadata.get("context_sha256")) == (source_hash, parquet_version(output), context_hash)


def write_parquet(rows, output, source_hash, context_hash=""):
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".stats-") as temporary:
        lines = Path(temporary) / "rows.jsonl"
        staging = Path(temporary) / output.name
        with lines.open("w", encoding="utf-8") as stream:
            for row in rows:
                stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        columns = STATS_COLUMNS.get(output.parent.parent.name)
        if columns is None:
            scan = "read_json_auto(?, format='newline_delimited', convert_strings_to_integers=false, sample_size=-1)"
            inputs = [str(lines)]
        else:
            scan = "read_json(?, format='newline_delimited', columns=?)"
            inputs = [str(lines), columns]
        with duckdb.connect(config={"threads": 1}) as db:
            db.execute(f"""
                COPY (SELECT * FROM {scan}) TO ? (
                    FORMAT PARQUET, COMPRESSION ZSTD,
                    KV_METADATA {{source_sha256: ?, transform_version: ?, context_sha256: ?}}
                )
            """, [*inputs, str(staging), source_hash, parquet_version(output), context_hash])
        staging.replace(output)


class Collector:
    def __init__(self, league, season, directory, refresh=False, *, timeout=REQUEST_TIMEOUT,
                 budget=None, local_only=False):
        self.league, self.season, self.directory = league, season, directory
        self.league_id, domain = LEAGUES[league]
        alternate = "wnba.com" if league == "nba" else "nba.com"
        self.domains = (domain, alternate)
        self.unreachable_until = {}
        self.headers = {k: v for k, v in NBAStatsHTTP.headers.items()
                        if k.lower() not in {"host", "referer"}}
        self.refresh = refresh
        self.timeout = timeout
        self.deadline = None if budget is None else time.monotonic() + budget
        self.local_only = local_only
        self.thread = local()
        self.pace = Lock()
        self.next_request = 0.0
        self.next_profile_request = 0.0
        self.profile_refusals = 0

    def request_timeout(self):
        if self.local_only:
            raise FileNotFoundError("No saved response; this run uses local data")
        remaining = self.timeout if self.deadline is None else self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Network time budget expired")
        read = min(self.timeout, remaining)
        return min(5, read), read

    def fetch(self, query):
        self.request_timeout()
        if not hasattr(self.thread, "session"):
            self.thread.session = requests.Session()
        domains = self.domains
        if self.league == "wnba" and query.endpoint == "commonplayerinfo":
            domains = domains[::-1]
        attempted = set()
        while len(attempted) < len(domains):
            with self.pace:
                now = time.monotonic()
                time.sleep(max(self.next_request - now, 0))
                self.next_request = now = time.monotonic()
                self.next_request += 0.4
                domain = min(
                    (entry for entry in domains if entry not in attempted),
                    key=lambda entry: self.unreachable_until.get(entry, 0) > now,
                )
            attempted.add(domain)
            url = f"https://stats.{domain}/stats/{query.endpoint}"
            headers = self.headers | {"Referer": f"https://www.{domain}/"}
            try:
                result = self.thread.session.get(url, params=query.parameters,
                                                 headers=headers, timeout=self.request_timeout())
                result.raise_for_status()
                return result.content, result.url
            except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as error:
                status = getattr(error.response, "status_code", None)
                if len(attempted) == len(domains) or (
                    status is not None and status not in {429, 500, 502, 503, 504}
                ):
                    raise
                with self.pace:
                    self.unreachable_until[domain] = time.monotonic() + 90
                if status == 429:
                    time.sleep(min(2, self.request_timeout()[1]))

    def fetch_nba_profile(self, player_id):
        self.request_timeout()
        with self.pace:
            if self.profile_refusals >= 3:
                raise PermissionError("NBA player pages declined repeated requests in this run")
            time.sleep(max(self.next_profile_request - time.monotonic(), 0))
            self.next_profile_request = time.monotonic() + 0.25
        if not hasattr(self.thread, "session"):
            self.thread.session = requests.Session()
        response = self.thread.session.get(
            f"https://www.nba.com/player/{player_id}",
            headers={"User-Agent": self.headers["User-Agent"]}, timeout=self.request_timeout(),
        )
        with self.pace:
            if response.status_code == 403:
                self.profile_refusals += 1
            elif response.ok:
                self.profile_refusals = 0
        response.raise_for_status()
        match = re.search(r'<script[^>]*\bid="__NEXT_DATA__"[^>]*>(.*?)</script>',
                          response.text, flags=re.DOTALL)
        if match is None:
            raise ValueError(f"NBA player page has no embedded profile for {player_id}")
        # Keep the embedded profile fields, which are the data used by the player page.
        info = json.loads(match[1])["props"]["pageProps"]["player"]["info"]
        return json.dumps(info, ensure_ascii=False).encode(), response.url

    def output(self, table, key):
        return self.directory / "stats" / table / self.season / f"{key}.parquet"

    def load(self, constructor, key, context=None, daily=False, **parameters):
        query = constructor(get_request=False, **parameters) if constructor else None
        endpoint = query.endpoint if query is not None else "nba_player_page"
        root = self.directory / "raw" / "stats" / endpoint / self.season
        raw = root / f"{key}.json.gz"
        receipt = root / f"{key}.receipt.json"
        now = datetime.now(timezone.utc)
        context = {"league": self.league, "league_id": self.league_id,
                   "season": self.season, **(context or {})}
        root.mkdir(parents=True, exist_ok=True)

        lock_name = sha256(key.encode()).hexdigest()[0]
        with (root / f".{lock_name}.lock").open("a") as lock:
            flock(lock, LOCK_EX)
            prior = None
            if raw.is_file() and receipt.is_file():
                try:
                    prior = json.loads(receipt.read_bytes())
                    saved = gzip.decompress(raw.read_bytes())
                    if sha256(saved).hexdigest() != prior["sha256"]:
                        prior = None
                except (OSError, ValueError, KeyError):
                    prior = None
            retry_empty = prior and prior["status"] == "unavailable" and self.league == "nba"
            expires = (daily or retry_empty) and prior and prior["observed_at_utc"][:10] != now.date().isoformat()
            reuse = prior and (self.local_only or not self.refresh and not expires)
            if reuse:
                payload, url, observed = saved, prior["url"], prior["observed_at_utc"]
            else:
                payload, url = (self.fetch(query) if query is not None
                                else self.fetch_nba_profile(context["player_id"]))
                observed = datetime.now(timezone.utc).isoformat()
            document = json.loads(payload)
            try:
                tables = normalize(endpoint, payload, document, context)
            except (ValueError, KeyError, TypeError, AttributeError) as error:
                if not reuse:
                    rejected = root / "rejected"
                    atomic_write(rejected / f"{key}.json.gz", gzip.compress(payload, mtime=0))
                    write_json(rejected / f"{key}.receipt.json", {
                        **failure(endpoint, key, error), "url": url,
                        "observed_at_utc": observed, "sha256": sha256(payload).hexdigest(),
                    })
                raise
            if endpoint == "leaguegamelog":
                self.repair_sides(tables.get("team_game_logs", []))
            hash_value = sha256(payload).hexdigest()
            metadata = {k: v for k, v in context.items()
                        if k not in {"scores", "outside_league_game_log"}}
            metadata["source_endpoint"] = endpoint
            context_hash = sha256(json.dumps(metadata, sort_keys=True).encode()).hexdigest()
            tables = {table: [row | metadata for row in rows] for table, rows in tables.items()}
            for rows in tables.values():
                for row in rows:
                    for column in ("game_id", "team_id", "player_id", "home_team_id",
                                   "away_team_id", "player_last_team_id"):
                        if row.get(column) is not None:
                            row[column] = str(row[column])
            for table, rows in tables.items():
                output = self.output(table, key)
                if not current_parquet(output, hash_value, context_hash):
                    write_parquet(rows, output, hash_value, context_hash)

            status = "ready" if tables else "unavailable"
            record = dict(endpoint=endpoint, key=key, status=status, sha256=hash_value, url=url,
                          observed_at_utc=observed, transform=TRANSFORM,
                          row_counts={name: len(rows) for name, rows in tables.items()})
            if status == "unavailable":
                record["reason"] = "The official endpoint returned no usable rows."
            if not reuse:
                atomic_write(raw, gzip.compress(payload, compresslevel=6, mtime=0))
            if record != prior:
                write_json(receipt, record)
            return record, tables

    def repair_sides(self, rows):
        undecided = defaultdict(list)
        for row in rows:
            if row["is_home"] is None:
                undecided[row["game_id"]].append(row)
        for game_id, pair in undecided.items():
            live = self.directory / "raw" / "box_scores" / f"boxscore_{game_id}.json"
            if self.league == "nba" and live.is_file():
                box = json.loads(live.read_bytes())["game"]
                if box["gameId"] != game_id or box["gameStatus"] != 3:
                    raise ValueError(f"Invalid live box score for {game_id}")
                home = box["homeTeam"]["teamId"]
                source = "nba_live_box_score"
            else:
                query = api.BoxScoreTraditionalV3(game_id=game_id, get_request=False)
                payload, _ = self.fetch(query)
                box = json.loads(payload)["boxScoreTraditional"]
                if box["gameId"] != game_id:
                    raise ValueError(f"Mismatched traditional box score for {game_id}")
                home = box["homeTeamId"]
                source = "boxscoretraditionalv3"
            if home not in {r["team_id"] for r in pair}:
                raise ValueError(f"Box-score home team not found in {game_id} team log")
            for row in pair:
                row["is_home"] = row["team_id"] == home
                row["home_away_source"] = source

    def season_log(self, phase):
        return self.load(api.LeagueGameLog, slug(phase), {"season_type": phase},
                         daily=self.league == "nba", league_id=self.league_id,
                         season=self.season, season_type_all_star=phase)

    def game(self, game_id, context):
        key = {"game_id": game_id, **context}
        records = []
        player_ids = set()
        for endpoint in (api.BoxScoreTraditionalV3, api.PlayByPlayV3,
                         api.GameRotation, api.BoxScoreHustleV2):
            try:
                extra = {"league_id": self.league_id} if endpoint == api.GameRotation else {}
                result, tables = self.load(endpoint, game_id, key, game_id=game_id, **extra)
                if context.get("outside_league_game_log") and endpoint == api.BoxScoreTraditionalV3:
                    teams = tables.get("traditional_team_games", [])
                    if teams:
                        self.additional_team_game_log(game_id, result["sha256"], teams)
                records.append(result)
                player_ids.update(str(r["player_id"]) for r in tables.get("traditional_player_games", []))
            except (OSError, ValueError, TypeError, KeyError, AttributeError, duckdb.Error) as error:
                records.append(failure(endpoint.endpoint, game_id, error))
        return player_ids, records

    def additional_team_game_log(self, game_id, source_hash, teams):
        output = self.output("team_game_logs", f"additional-{game_id}")
        if current_parquet(output, source_hash):
            return
        columns = {
            "fgm": "field_goals_made", "fga": "field_goals_attempted",
            "fg_pct": "field_goals_percentage", "fg3_m": "three_pointers_made",
            "fg3_a": "three_pointers_attempted", "fg3_pct": "three_pointers_percentage",
            "ftm": "free_throws_made", "fta": "free_throws_attempted",
            "ft_pct": "free_throws_percentage", "oreb": "rebounds_offensive",
            "dreb": "rebounds_defensive", "reb": "rebounds_total",
            "ast": "assists", "stl": "steals", "blk": "blocks", "tov": "turnovers",
            "pf": "fouls_personal", "pts": "points", "plus_minus": "plus_minus_points",
        }
        rows = []
        for team, opponent in (teams, teams[::-1]):
            row = {key: team[key] for key in
                   ("game_id", "game_date_et", "season", "league", "league_id",
                    "season_type", "team_id", "is_home")}
            code = team["team_tricode"]
            location = "vs." if row["is_home"] else "@"
            row.update(team_abbreviation=code,
                       team_name=f"{team['team_city']} {team['team_name']}".strip(),
                       matchup=f"{code} {location} {opponent['team_tricode']}",
                       wl="W" if team["points"] > opponent["points"] else "L",
                       home_away_source="boxscoretraditionalv3",
                       source_endpoint="boxscoretraditionalv3")
            row.update({short: team.get(full) for short, full in columns.items()})
            rows.append(row)
        write_parquet(rows, output, source_hash)

    def scoreboard(self, day):
        return self.load(api.ScoreboardV3, day, {"game_date_et": day},
                         league_id=self.league_id, game_date=day)[1].get("stats_scoreboard_games", [])

    def nba_profile(self, player_id):
        return self.load(None, player_id, {"player_id": player_id})[0]

    def bio(self, player_id):
        directory = self.directory / "raw" / "stats"
        stat_capture = directory / "commonplayerinfo" / self.season / f"{player_id}.receipt.json"
        page_capture = directory / "nba_player_page" / self.season / f"{player_id}.receipt.json"
        if self.league == "nba" and not self.refresh and not stat_capture.is_file() and page_capture.is_file():
            return self.nba_profile(player_id)
        try:
            result, _ = self.load(api.CommonPlayerInfo, player_id, {"player_id": player_id},
                                  player_id=player_id, league_id_nullable=self.league_id)
        except requests.RequestException:
            if self.league != "nba":
                raise
            return self.nba_profile(player_id)
        if self.league == "nba" and result["status"] == "unavailable":
            return self.nba_profile(player_id)
        return result

    def defense(self, phase, category):
        key = f"{slug(phase)}-{slug(category)}"
        return self.load(api.LeagueDashPtDefend, key,
                         {"season_type": phase, "defense_category": category},
                         daily=self.league == "nba", league_id=self.league_id,
                         per_mode_simple="Totals", season=self.season,
                         season_type_all_star=phase, defense_category=category)[0]


def failure(endpoint, key, error):
    return dict(endpoint=endpoint, key=key, status="failed",
                reason=f"{type(error).__name__}: {error}")


def game_index(tables):
    grouped = defaultdict(list)
    for row in tables:
        grouped[row["game_id"]].append(row)
    index = {}
    for game_id, rows in grouped.items():
        if len(rows) != 2:
            raise ValueError(f"Expected exactly two rows for {game_id} across all season phases")
        index[game_id] = dict(game_date_et=rows[0]["game_date_et"],
                              season_type=rows[0]["season_type"],
                              scores={r["is_home"]: r["pts"] for r in rows})
    return index


def wnba_archive(collector, team_rows):
    manifest = collector.directory / "raw" / "play_by_play" / collector.season / "manifest.json"
    if not manifest.is_file():
        return {}, None
    archive = json.loads(manifest.read_bytes())["games"]
    official = defaultdict(list)
    for row in team_rows:
        official[row["game_id"]].append(row)

    def match_key(day, home, away, home_pts, away_pts):
        return day, slug(home), slug(away), int(home_pts), int(away_pts)

    identities = defaultdict(list)
    for game_id, pair in official.items():
        home, = (r for r in pair if r["is_home"])
        away, = (r for r in pair if not r["is_home"])
        key = match_key(home["game_date_et"], home["team_name"], away["team_name"],
                        home["pts"], away["pts"])
        identities[key].append(game_id)

    links = []
    unmatched = []
    extra = {}
    scoreboards = {}

    def team_matches(expected, row, side):
        city, name = row[f"{side}_city"], row[f"{side}_name"]
        normalized = slug(expected)
        aliases = {slug(name), slug(city + " " + name)}
        if name.lower().endswith(" national team"):
            aliases.add(slug(name[:-len(" national team")]))
        return normalized in aliases

    for game in archive:
        day = game["date_et"]
        score = game["final_score"]
        key = match_key(day, game["home_team"], game["away_team"], score["home"], score["away"])
        candidates = identities[key]
        if not candidates:
            if day not in scoreboards:
                try:
                    scoreboards[day] = collector.scoreboard(day)
                except (OSError, ValueError, KeyError, TypeError, duckdb.Error):
                    scoreboards[day] = []
            candidates = [row["game_id"] for row in scoreboards[day]
                          if (row["home_score"], row["away_score"]) == (score["home"], score["away"])
                          and team_matches(game["home_team"], row, "home")
                          and team_matches(game["away_team"], row, "away")]
        if len(candidates) != 1:
            unmatched.append(game["game_id"])
            continue
        game_id = candidates[0]
        if game_id not in official:
            phase = {"commissioners_cup_final": "Commissioners Cup",
                     "all_star": "All Star", "preseason": "Pre Season"}.get(game["season_phase"],
                                                                           "Regular Season")
            extra[game_id] = dict(game_date_et=day, season_type=phase,
                                  outside_league_game_log=True,
                                  scores={True: score["home"], False: score["away"]})
        links.append(dict(game_id=game_id, archive_game_id=game["game_id"],
                          archive_source=game["source"], game_date_et=day))
    check_keys(links, "game_id")
    check_keys(links, "archive_game_id")
    if links:
        digest = sha256(json.dumps(links, sort_keys=True).encode()).hexdigest()
        output = collector.output("archive_game_ids", "games")
        if not current_parquet(output, digest):
            write_parquet(links, output, digest)
    return extra, dict(matched=len(links), archive_games=len(archive), unmatched=unmatched)


def collect_stats(league, season, data_dir, *, game_ids=None, game_date=None,
                  limit=None, refresh=False, timeout=REQUEST_TIMEOUT, budget=None, local_only=False):
    collector = Collector(league, season, data_dir, refresh, timeout=timeout,
                          budget=budget, local_only=local_only)
    start = datetime.now(timezone.utc)
    records, team_rows = [], []
    phases = ["Regular Season", "Playoffs"]
    if game_ids and league == "nba":
        phases = sorted({SEASON_TYPES.get(game[2], "Regular Season") for game in game_ids})
    elif league == "wnba":
        phases.insert(0, "Pre Season")
    elif date.today().isoformat() < f"{int(season[:4]) + 1}-04-01":
        phases.remove("Playoffs")

    for phase in phases:
        try:
            record, tables = collector.season_log(phase)
            records.append(record)
            team_rows.extend(tables.get("team_game_logs", []))
        except (OSError, ValueError, TypeError, KeyError, duckdb.Error) as error:
            records.append(failure("leaguegamelog", slug(phase), error))

    index = game_index(team_rows)
    archive_report = None
    if league == "wnba":
        extra, archive_report = wnba_archive(collector, team_rows)
        index.update(extra)

    candidates = sorted(game_ids if game_ids is not None else index.keys(), reverse=True)
    if game_date is not None and game_ids is None:
        candidates = [gid for gid in candidates if index[gid]["game_date_et"] == game_date]
    if limit:
        candidates = candidates[:limit]
    ids = set()
    if local_only:
        saved_profiles = data_dir / "stats" / "player_info" / season
        ids.update(profile.stem for profile in saved_profiles.glob("*.parquet"))

    def run_game(game_id):
        if not re.fullmatch(collector.league_id + r"[0-9]{8}", game_id) or game_id[3:5] != season[2:4]:
            return set(), [failure("game_id", game_id, ValueError("ID is outside this league and season"))]
        context = index.get(game_id, {"game_date_et": game_date,
                                     "season_type": SEASON_TYPES.get(game_id[2], "Unknown")})
        return collector.game(game_id, context)

    def bio(pid):
        try:
            return collector.bio(pid)
        except (OSError, ValueError, TypeError, KeyError, duckdb.Error) as error:
            return failure("commonplayerinfo", pid, error)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for position, (players, results) in enumerate(pool.map(run_game, candidates), 1):
            ids.update(players)
            records.extend(results)
            if position % 50 == 0:
                print(f"{league.upper()}: checked {position}/{len(candidates)} Stats games", flush=True)
        records.extend(pool.map(bio, sorted(ids)))

    for phase in ("Regular Season", "Playoffs"):
        if not any(row["season_type"] == phase for row in team_rows):
            continue
        for category in DEFENSE:
            try:
                records.append(collector.defense(phase, category))
            except (OSError, ValueError, TypeError, KeyError, duckdb.Error) as error:
                records.append(failure("leaguedashptdefend", f"{phase} {category}", error))

    counts = dict(Counter(r["status"] for r in records))
    required = {"boxscoretraditionalv3", "playbyplayv3", "gamerotation", "commonplayerinfo"}
    if league == "nba":
        required.add("boxscorehustlev2")
    incomplete = counts.get("failed") or any(
        r["status"] == "unavailable" and r["endpoint"] in required for r in records
    )
    summary = dict(league=league, season=season, game_count=len(candidates), counts=counts,
                   archive=archive_report, request_timeout_seconds=timeout,
                   network_budget_seconds=budget, local_only=local_only,
                   started_at_utc=start.isoformat(),
                   finished_at_utc=datetime.now(timezone.utc).isoformat(),
                   status="partial" if incomplete else "complete")
    report = data_dir / "stats" / "runs" / f"{season}-{start:%Y%m%dT%H%M%S%fZ}.json"
    write_json(report, summary | {"requests": records})
    return summary | {"report": str(report)}


def has_game_stats(data_dir, season, game_id):
    tables = ("traditional_player_games", "traditional_team_games", "play_by_play_v3",
              "game_rotations", "hustle_player_games", "hustle_team_games")
    return all((data_dir / "stats" / table / season / f"{game_id}.parquet").is_file()
               for table in tables)


def nba_season(day):
    start = day.year if day.month >= 9 else day.year - 1
    return f"{start}-{(start + 1) % 100:02d}"


def positive_seconds(value):
    try:
        seconds = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("Enter a positive number of seconds") from error
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("Enter a positive number of seconds")
    return seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("league", choices=LEAGUES)
    parser.add_argument("season", help="NBA starting/ending years such as 2026-27, or WNBA year such as 2026")
    games = parser.add_mutually_exclusive_group()
    games.add_argument("--game", action="append", help="Restrict game detail to this official game ID")
    games.add_argument("--date", type=date.fromisoformat, help="Restrict game detail to this Eastern date")
    parser.add_argument("--limit", type=int, help="Maximum games to check in a pilot")
    sources = parser.add_mutually_exclusive_group()
    sources.add_argument("--refresh", action="store_true", help="Fetch fresh responses even with a local capture")
    sources.add_argument("--local-only", action="store_true", help="Rebuild tables from saved responses")
    parser.add_argument("--timeout", type=positive_seconds, default=REQUEST_TIMEOUT,
                        help="Per-request read timeout in seconds (default: %(default)s)")
    parser.add_argument("--budget", type=positive_seconds,
                        help="Stop starting network requests after this many seconds")
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR, help="Root that contains the league folders")
    args = parser.parse_args()
    season_format = r"\d{4}-\d{2}" if args.league == "nba" else r"\d{4}"
    if not re.fullmatch(season_format, args.season) or args.limit is not None and args.limit < 1:
        parser.error("Enter a valid season and a positive limit")
    result = collect_stats(args.league, args.season, args.data_dir / args.league,
                           game_ids=args.game, game_date=args.date.isoformat() if args.date else None,
                           limit=args.limit, refresh=args.refresh, timeout=args.timeout,
                           budget=args.budget, local_only=args.local_only)
    archive = result.get("archive")
    if archive:
        result["archive"] = archive | {"unmatched": len(archive["unmatched"])}
    print(json.dumps(result, indent=2))
    return int(result["status"] == "partial")


if __name__ == "__main__":
    raise SystemExit(main())
