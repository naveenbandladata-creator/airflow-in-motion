"""IPL Platform v2: shared pieces for the ingest and standings dags."""
import json
from pathlib import Path

from airflow.sdk import Asset

INCOMING = Path("/opt/airflow/data/ipl/incoming/platform")
PROCESSED = Path("/opt/airflow/data/ipl/processed/platform")
PLATFORM_BALLS = Asset("ipl_platform_balls")

CREATE = """
CREATE TABLE IF NOT EXISTS p2_matches (match_id TEXT PRIMARY KEY, match_date DATE, stage TEXT,
                                       team1 TEXT, team2 TEXT, winner TEXT);
CREATE TABLE IF NOT EXISTS p2_balls (match_id TEXT, innings INT, over_no INT, ball_no INT, batter TEXT,
                                     bowler TEXT, runs_batter INT, wicket_kind TEXT, super_over BOOLEAN);
"""


def read_match(path):
    """One Cricsheet file -> (match row, list of ball rows)."""
    m = json.loads(Path(path).read_text())
    info, mid = m["info"], Path(path).stem
    ev = info.get("event", {})
    stage = ev.get("stage") or f"Match {ev.get('match_number', '?')}"
    match = (mid, info["dates"][0], stage, info["teams"][0], info["teams"][1], info["outcome"].get("winner"))
    balls = []
    for i, inn in enumerate(m["innings"], start=1):
        for ov in inn["overs"]:
            for b, d in enumerate(ov["deliveries"], start=1):
                w = (d.get("wickets") or [{}])[0]
                balls.append((mid, i, ov["over"], b, d["batter"], d["bowler"], d["runs"]["batter"], w.get("kind"),
                              bool(inn.get("super_over", False))))
    return match, balls
