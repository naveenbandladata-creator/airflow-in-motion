"""Bowling numbers, kept apart from the dag so a test can check them without Airflow or a database."""
from collections import Counter

# Wickets that count for the bowler. A run out does not.
BOWLER_WICKETS = {"bowled", "caught", "lbw", "stumped", "caught and bowled", "hit wicket"}


def wicket_counts(balls):
    """balls: (bowler, wicket_kind) pairs. Returns wickets per bowler."""
    counts = Counter()
    for bowler, kind in balls:
        if kind in BOWLER_WICKETS:
            counts[bowler] += 1
    return counts
