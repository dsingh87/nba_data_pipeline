"""Convert league Stats responses into queryable rows with validated keys."""

from collections import defaultdict
from datetime import date
import re

from nba_api.stats.library.http import NBAStatsResponse


def column_name(name):
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name).lower()
    return {"person_id": "player_id", "close_def_person_id": "player_id",
            "game_date": "game_date_et"}.get(name, name)


def datasets(payload, endpoint, document):
    response = NBAStatsResponse(payload, 200, "")
    nested = endpoint if "resultSet" not in document and "resultSets" not in document else None
    return {
        name: [dict(zip(map(column_name, table["headers"]), values, strict=True))
               for values in table["data"]]
        for name, table in response.get_data_sets(endpoint=nested).items()
    }


def check_keys(rows, *columns):
    seen = set()
    for row in rows:
        key = tuple(row.get(column) for column in columns)
        if any(value is None or value == "" for value in key) or key in seen:
            raise ValueError(f"Missing or duplicate {columns}: {key}")
        seen.add(key)


def team_games(rows, league_id, season):
    check_keys(rows, "game_id", "team_id")
    by_game = defaultdict(list)
    for row in rows:
        game_id = row["game_id"]
        if not re.fullmatch(league_id + r"[0-9]{8}", game_id) or game_id[3:5] != season[2:4]:
            raise ValueError(f"Unexpected game ID {game_id} for {league_id}/{season}")
        date.fromisoformat(row["game_date_et"])
        row["is_home"] = " vs. " in row["matchup"]
        row["home_away_source"] = "league_game_log"
        by_game[game_id].append(row)
    for game_id, pair in by_game.items():
        if len(pair) != 2 or len({r["game_date_et"] for r in pair}) != 1:
            raise ValueError(f"Expected two same-date team rows for {game_id}")
        if {r["is_home"] for r in pair} != {True, False}:
            for row in pair:
                row["is_home"] = None
                row["home_away_source"] = None
    return by_game


def box_tables(tables, game, request_id, expected, hustle):
    if game["gameId"] != request_id:
        raise ValueError(f"Unexpected box score for {request_id}")
    teams = tables["TeamStats"]
    players = tables["PlayerStats"]
    if hustle:
        players = [row for row in players if int(row["player_id"] or 0) > 0]
    if not teams or not players:
        raise ValueError(f"Incomplete box score for {request_id}")
    if (len(teams) != 2 or {r["team_id"] for r in teams} !=
            {game["homeTeamId"], game["awayTeamId"]}):
        raise ValueError(f"Box score team IDs disagree for {request_id}")
    check_keys(players, "player_id")
    prefix = "hustle" if hustle else "traditional"
    result = {f"{prefix}_player_games": players, f"{prefix}_team_games": teams}
    for rows in result.values():
        for row in rows:
            row["is_home"] = row["team_id"] == game["homeTeamId"]
            if not hustle and "position" in row:
                row["starter"] = bool(row["position"])
    if not hustle:
        if expected and {r["is_home"]: int(r["points"]) for r in teams} != expected:
            raise ValueError(f"Box score final score disagrees for {request_id}")
        splits = tables["TeamStarterBenchStats"]
        # nba_api returns each team's starters followed by its bench.
        if len(splits) == 4:
            for i, row in enumerate(splits):
                row["is_home"] = row["team_id"] == game["homeTeamId"]
                row["starter"] = i % 2 == 0
            check_keys(splits, "team_id", "starter")
            result["traditional_starter_bench"] = splits
    return result


def normalize(endpoint, payload, document, context):
    game_id = context.get("game_id")
    if endpoint == "boxscorehustlev2":
        game = document["boxScoreHustle"]
        if game["gameId"] != game_id:
            raise ValueError(f"Unexpected hustle game ID for {game_id}")
        has_players = [any(int(player.get("personId") or 0) > 0 for player in game[side]["players"])
                       for side in ("homeTeam", "awayTeam")]
        # Some untracked games contain a dummy ID of 0 with a zero-filled stat line.
        if not any(has_players):
            return {}
        if not all(has_players):
            raise ValueError(f"Hustle players are missing for one team in {game_id}")
    if endpoint in ("boxscoretraditionalv3", "playbyplayv3"):
        key = "game" if endpoint == "playbyplayv3" else "boxScoreTraditional"
        game = document[key]
        if game["gameId"] != game_id:
            raise ValueError(f"Unexpected game ID for {game_id}")
        if endpoint == "playbyplayv3" and not game["actions"]:
            return {}
        if endpoint != "playbyplayv3" and not any(
            game[side]["players"] for side in ("homeTeam", "awayTeam")
        ):
            return {}

    if endpoint == "nba_player_page":
        if str(document["PERSON_ID"]) != context["player_id"]:
            raise ValueError("Unexpected player ID on the NBA profile")
        return {"player_info": [{column_name(name): value for name, value in document.items()}]}
    if endpoint == "scoreboardv3":
        board = document["scoreboard"]
        if board["gameDate"] != context["game_date_et"]:
            raise ValueError("Scoreboard date disagrees with the request")
        rows = []
        for game in board["games"]:
            if game["gameStatus"] != 3:
                continue
            row = {"game_id": game["gameId"]}
            for side in ("home", "away"):
                team = game[f"{side}Team"]
                row.update({f"{side}_city": team["teamCity"], f"{side}_name": team["teamName"],
                            f"{side}_score": int(team["score"])})
            rows.append(row)
        check_keys(rows, "game_id")
        return {"stats_scoreboard_games": rows} if rows else {}
    tables = datasets(payload, endpoint, document)
    if endpoint == "leaguegamelog":
        rows = tables["LeagueGameLog"]
        team_games(rows, context["league_id"], context["season"])
        return {"team_game_logs": rows} if rows else {}
    if endpoint in ("boxscoretraditionalv3", "boxscorehustlev2"):
        return box_tables(tables, game, game_id, context.get("scores"),
                          endpoint == "boxscorehustlev2")
    if endpoint == "playbyplayv3":
        rows = tables["PlayByPlay"]
        check_keys(rows, "action_id")
        for index, row in enumerate(rows, 1):
            row["event_sequence"] = index
        scores = [(str(r["score_home"]), str(r["score_away"])) for r in rows
                  if str(r["score_home"]).isdigit() and str(r["score_away"]).isdigit()]
        expected = context.get("scores")
        if expected and (not scores or scores[-1] != (str(expected[True]), str(expected[False]))):
            raise ValueError(f"Play-by-play final score disagrees for {game_id}")
        return {"play_by_play_v3": rows}
    if endpoint == "gamerotation":
        rows = []
        for side in ("AwayTeam", "HomeTeam"):
            for row in tables[side]:
                if str(row["game_id"]) != game_id:
                    raise ValueError(f"Unexpected rotation game ID for {game_id}")
                row["is_home"] = side == "HomeTeam"
                row["in_elapsed_seconds"] = row["in_time_real"] / 10
                row["out_elapsed_seconds"] = row["out_time_real"] / 10
                if not 0 <= row["in_elapsed_seconds"] <= row["out_elapsed_seconds"]:
                    raise ValueError(f"Invalid stint for {game_id}")
                rows.append(row)
        if not rows:
            return {}
        if {row["is_home"] for row in rows} != {True, False}:
            raise ValueError(f"Expected rotations for both teams in {game_id}")
        check_keys(rows, "team_id", "player_id", "in_time_real", "out_time_real")
        return {"game_rotations": rows}
    if endpoint == "commonplayerinfo":
        rows = tables["CommonPlayerInfo"]
        if not rows:
            return {}
        if len(rows) != 1 or str(rows[0]["player_id"]) != context["player_id"]:
            raise ValueError("Unexpected player ID in bio response")
        return {"player_info": rows}
    if endpoint == "leaguedashptdefend":
        rows = tables["LeagueDashPTDefend"]
        check_keys(rows, "player_id")
        standardize_defense(rows, context["defense_category"])
        return {"shot_defense": rows} if rows else {}
    raise ValueError(f"Unsupported Stats endpoint {endpoint}")


# These feeds vary by category or return null-only fields in some partitions.
# Pin the query columns so a whole folder can be scanned with one schema.
STATS_COLUMNS = {
    "team_game_logs": {
        **dict.fromkeys(("season_id", "team_id", "team_abbreviation", "team_name",
                         "game_id", "matchup", "wl"), "VARCHAR"),
        "game_date_et": "DATE",
        **dict.fromkeys(("min", "fgm", "fga", "fg3_m", "fg3_a", "ftm", "fta",
                         "oreb", "dreb", "reb", "ast", "stl", "blk", "tov", "pf",
                         "pts", "video_available"), "BIGINT"),
        **dict.fromkeys(("fg_pct", "fg3_pct", "ft_pct", "plus_minus"), "DOUBLE"),
        "is_home": "BOOLEAN",
        **dict.fromkeys(("home_away_source", "league", "league_id", "season",
                         "season_type", "source_endpoint"), "VARCHAR"),
    },
    "shot_defense": {
        **dict.fromkeys(("player_id", "player_name", "player_last_team_id",
                         "player_last_team_abbreviation", "player_position"), "VARCHAR"),
        "age": "DOUBLE",
        "gp": "BIGINT",
        "g": "BIGINT",
        "freq": "DOUBLE",
        "d_fgm": "BIGINT",
        "d_fga": "BIGINT",
        **dict.fromkeys(("d_fg_pct", "normal_fg_pct", "pct_plusminus"), "DOUBLE"),
        **dict.fromkeys(("league", "league_id", "season", "season_type",
                         "defense_category", "source_endpoint"), "VARCHAR"),
    },
    "player_info": {
        **dict.fromkeys(("player_id", "first_name", "last_name", "display_first_last",
                         "display_last_comma_first", "display_fi_last", "player_slug"), "VARCHAR"),
        "birthdate": "TIMESTAMP",
        **dict.fromkeys(("school", "country", "last_affiliation", "height", "weight"), "VARCHAR"),
        "season_exp": "BIGINT",
        **dict.fromkeys(("jersey", "position", "rosterstatus", "games_played_current_season_flag",
                         "team_id", "team_name", "team_abbreviation", "team_code",
                         "team_city", "playercode"), "VARCHAR"),
        "from_year": "BIGINT",
        "to_year": "BIGINT",
        **dict.fromkeys(("dleague_flag", "nba_flag", "games_played_flag", "draft_year",
                         "draft_round", "draft_number", "greatest_75_flag"), "VARCHAR"),
        "supplemental_status": "BIGINT",
        "seasons": "VARCHAR[]",
        "element": "JSON",
        **dict.fromkeys(("league", "league_id", "season", "source_endpoint"), "VARCHAR"),
    },
    "play_by_play_v3": {
        "game_id": "VARCHAR", "action_number": "BIGINT", "clock": "VARCHAR", "period": "BIGINT",
        **dict.fromkeys(("team_id", "team_tricode", "player_id", "player_name", "player_name_i"),
                        "VARCHAR"),
        "x_legacy": "DOUBLE", "y_legacy": "DOUBLE", "shot_distance": "BIGINT",
        "shot_result": "VARCHAR", "is_field_goal": "BIGINT", "score_home": "VARCHAR",
        "score_away": "VARCHAR", "points_total": "BIGINT", "location": "VARCHAR",
        "description": "VARCHAR", "action_type": "VARCHAR", "sub_type": "VARCHAR",
        **dict.fromkeys(("video_available", "shot_value", "action_id", "event_sequence"), "BIGINT"),
        **dict.fromkeys(("league", "league_id", "season"), "VARCHAR"),
        "game_date_et": "DATE", "season_type": "VARCHAR", "source_endpoint": "VARCHAR",
    },
}


DEFENSE_FIELDS = {
    "Overall": ("d_fgm", "d_fga", "d_fg_pct", "normal_fg_pct", "pct_plusminus"),
    "2 Pointers": ("fg2_m", "fg2_a", "fg2_pct", "ns_fg2_pct", "plusminus"),
    "3 Pointers": ("fg3_m", "fg3_a", "fg3_pct", "ns_fg3_pct", "plusminus"),
    "Less Than 6Ft": ("fgm_lt_06", "fga_lt_06", "lt_06_pct", "ns_lt_06_pct", "plusminus"),
    "Less Than 10Ft": ("fgm_lt_10", "fga_lt_10", "lt_10_pct", "ns_lt_10_pct", "plusminus"),
    "Greater Than 15Ft": ("fgm_gt_15", "fga_gt_15", "gt_15_pct", "ns_gt_15_pct", "plusminus"),
}


def standardize_defense(rows, category):
    reference = DEFENSE_FIELDS["Overall"]
    original = DEFENSE_FIELDS[category]
    for row in rows:
        common = {key: row[source] for key, source in zip(reference, original, strict=True)}
        row.update(common)
