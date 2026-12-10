"""Shared helpers for the IPL dags (no dag in this file, so Airflow does not parse it as one)."""
import json
from pathlib import Path

MATCHES = Path("/opt/airflow/data/ipl/matches")
COLUMNS = ["match_id", "innings", "over_no", "ball_no", "batting_team", "batter", "bowler",
           "runs_batter", "runs_extras", "runs_total", "wicket_kind", "player_out", "super_over"]


def read_balls(folder=MATCHES):
    """Yield one row per ball, from every match file. Super overs are kept, and marked (official batting records leave them out)."""
    for f in sorted(Path(folder).glob("*.json")):
        m = json.loads(f.read_text())
        for i, inn in enumerate(m.get("innings", []), start=1):
            for ov in inn.get("overs", []):
                for b, d in enumerate(ov["deliveries"], start=1):
                    w = (d.get("wickets") or [{}])[0]
                    yield [f.stem, i, ov["over"], b, inn["team"], d["batter"], d["bowler"],
                           d["runs"]["batter"], d["runs"]["extras"], d["runs"]["total"],
                           w.get("kind"), w.get("player_out"), bool(inn.get("super_over", False))]
