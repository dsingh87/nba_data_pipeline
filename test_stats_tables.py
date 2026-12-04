import json
import unittest
from pathlib import Path
from unittest.mock import patch

from stats_pipeline import Collector, positive_seconds
from stats_tables import normalize, standardize_defense


class StatsTablesTest(unittest.TestCase):
    def test_legacy_team_log_preserves_string_game_id_and_home_side(self):
        game_id = "0022600326"
        document = {"resultSets": [{
            "name": "LeagueGameLog",
            "headers": ["GAME_ID", "TEAM_ID", "GAME_DATE", "MATCHUP"],
            "rowSet": [
                [game_id, 123, "2026-12-01", "ABC vs. XYZ"],
                [game_id, 456, "2026-12-01", "XYZ @ ABC"],
            ],
        }]}
        result = normalize("leaguegamelog", json.dumps(document), document,
                           {"league_id": "00", "season": "2026-27"})
        home, away = result["team_game_logs"]
        self.assertEqual(home["game_id"], game_id)
        self.assertTrue(home["is_home"])
        self.assertFalse(away["is_home"])

    def test_zero_filled_wnba_hustle_placeholders_are_unavailable(self):
        fake_player = {"personId": 0, "statistics": {"deflections": 0}}
        team = {"players": [fake_player], "statistics": {"deflections": 0}}
        document = {"boxScoreHustle": {"gameId": "1042600307",
                                      "homeTeam": team, "awayTeam": team}}
        result = normalize("boxscorehustlev2", json.dumps(document), document,
                           {"game_id": "1042600307"})
        self.assertEqual(result, {})

    def test_rotation_times_are_elapsed_seconds(self):
        game_id = "1022600211"
        headers = ["GAME_ID", "TEAM_ID", "PERSON_ID", "IN_TIME_REAL", "OUT_TIME_REAL"]
        document = {"resultSets": [
            {"name": "AwayTeam", "headers": headers,
             "rowSet": [[game_id, 123, 1, 125.0, 527.0]]},
            {"name": "HomeTeam", "headers": headers,
             "rowSet": [[game_id, 456, 2, 0.0, 490.0]]},
        ]}
        result = normalize("gamerotation", json.dumps(document), document, {"game_id": game_id})
        away, home = result["game_rotations"]
        self.assertEqual((away["in_elapsed_seconds"], away["out_elapsed_seconds"]), (12.5, 52.7))
        self.assertTrue(home["is_home"])
        self.assertEqual(home["out_elapsed_seconds"], 49.0)


    def test_distance_defense_populates_the_common_columns(self):
        row = dict(fgm_lt_06=12, fga_lt_06=25, lt_06_pct=.48,
                   ns_lt_06_pct=.55, plusminus=-.07)
        standardize_defense([row], "Less Than 6Ft")
        self.assertEqual([row[key] for key in
                          ("d_fgm", "d_fga", "d_fg_pct", "normal_fg_pct", "pct_plusminus")],
                         [12, 25, .48, .55, -.07])

    def test_network_budget_shortens_and_stops_requests(self):
        with patch("stats_pipeline.time.monotonic", side_effect=[1, 2.5, 4]):
            collector = Collector("nba", "2026-27", Path("."), timeout=8, budget=2)
            self.assertEqual(collector.request_timeout(), (.5, .5))
            with self.assertRaises(TimeoutError):
                collector.request_timeout()

    def test_network_timeout_must_be_positive_and_finite(self):
        from argparse import ArgumentTypeError

        for value in ("0", "-10", "nan", "inf"):
            with self.subTest(value=value), self.assertRaises(ArgumentTypeError):
                positive_seconds(value)


if __name__ == "__main__":
    unittest.main()
