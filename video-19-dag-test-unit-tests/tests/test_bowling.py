"""Unit tests for ipl_lib/bowling.py. No Airflow, no database: runs in well under a second."""
from ipl_lib.bowling import wicket_counts


def test_bowled_and_caught_count():
    balls = [("Bumrah", "bowled"), ("Bumrah", "caught"), ("Bumrah", None)]
    assert wicket_counts(balls)["Bumrah"] == 2


def test_run_out_is_not_the_bowlers_wicket():
    balls = [("Bumrah", "bowled"), ("Bumrah", "run out")]
    assert wicket_counts(balls)["Bumrah"] == 1


def test_no_wickets():
    assert wicket_counts([("Bumrah", None)])["Bumrah"] == 0
