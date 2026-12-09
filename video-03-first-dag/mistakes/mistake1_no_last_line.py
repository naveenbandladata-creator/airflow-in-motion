from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["airflow-in-motion"])
def cricket_scores():

    @task
    def get_scores():
        return {"Kohli": 82, "Gill": 47, "Rohit": 65}

    @task
    def find_top_scorer(scores):
        name = max(scores, key=scores.get)
        return f"{name} with {scores[name]} runs"

    @task
    def announce(top):
        print("Top scorer today:", top)

    announce(find_top_scorer(get_scores()))

# MISTAKE: the line `cricket_scores()` is missing, so this dag never appears (and no error is shown).
