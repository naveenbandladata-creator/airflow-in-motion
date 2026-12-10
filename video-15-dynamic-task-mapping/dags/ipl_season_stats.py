"""Phase 2, Episode 4: dynamic task mapping. One task per IPL season, created at run time."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"],
     params={"from_year": Param(2008, type="integer", description="First season to include")})
def ipl_season_stats():
    @task
    def list_seasons():
        start = get_current_context()["params"]["from_year"]
        rows = PostgresHook(postgres_conn_id="ipl_postgres").get_records(
            "SELECT DISTINCT season FROM matches ORDER BY season")
        seasons = [r[0] for r in rows if int(r[0][:4]) >= start - 1 and (int(r[0][:4]) >= start or "/" in r[0])]
        print(f"{len(seasons)} seasons: {seasons}")
        return seasons

    @task(map_index_template="{{ season_label }}")
    def summarize(season, top_n):
        get_current_context()["season_label"] = season
        hook = PostgresHook(postgres_conn_id="ipl_postgres")
        matches = hook.get_first("SELECT count(*) FROM matches WHERE season = %s", parameters=(season,))[0]
        champion = hook.get_first("SELECT winner FROM matches WHERE season = %s AND stage = 'Final'", parameters=(season,))
        best = hook.get_records("""
            SELECT d.batter, SUM(d.runs_batter) FROM deliveries d JOIN matches m ON m.match_id = d.match_id
            WHERE m.season = %s AND NOT d.super_over GROUP BY d.batter ORDER BY 2 DESC LIMIT %s""", parameters=(season, top_n))
        out = {"season": season, "matches": matches, "champion": champion[0] if champion else None,
               "top_scorer": best[0][0], "runs": best[0][1]}
        print(out)
        return out

    @task
    def champions(results):
        results = list(results)
        titles = {}
        for r in results:
            print(f"{r['season']:>8}  {r['champion']:<28} top scorer {r['top_scorer']} {r['runs']}")
            titles[r["champion"]] = titles.get(r["champion"], 0) + 1
        for team, n in sorted(titles.items(), key=lambda t: -t[1]):
            print(f"{n} titles: {team}")
        return len(results)

    champions(summarize.partial(top_n=1).expand(season=list_seasons()))


ipl_season_stats()
