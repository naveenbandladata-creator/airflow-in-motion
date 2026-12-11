# Episode 27 (Phase 3, Ep 5): dbt with Cosmos (every model becomes an Airflow task)

Versions: astronomer-cosmos 1.16.0 (inside Airflow), dbt-core 1.11.17 + dbt-postgres 1.11.0 (in `/opt/airflow/dbt_venv`, see the Dockerfile in video 26).

## Files
- `dbt/ipl/`: the dbt project. Put it in your dags folder as `dags/dbt/ipl`.
  - `stg_balls` (view): one row per ball, with its season
  - `batting_by_season` (table): runs, fours and sixes per batter per season
  - `orange_cap` (table): the top run scorer of every season; tests: `season` unique and not null
  - `sources.yml`: `matches.match_id` unique and not null
- `dags/ipl_dbt.py`: `DbtDag`. The login comes from the Airflow connection `ipl_dbt` (no profiles.yml).
- `mistakes/mistake_dbt_readonly.py`: the same dag with the read-only user from video 23.

## Database users
```sql
CREATE ROLE ipl_transformer LOGIN PASSWORD '...';
CREATE SCHEMA analytics AUTHORIZATION ipl_transformer;
GRANT USAGE ON SCHEMA public TO ipl_transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ipl_transformer;
```
Connection `ipl_dbt` lives in Vault: `vault kv put airflow/connections/ipl_dbt conn_uri=postgresql://ipl_transformer:...@postgres:5432/ipl`

## What we saw (real)
- Cosmos parse: `It took 12.2s to parse the dbt project for DAG using LoadMode.DBT_LS`
- Read-only user: `Database Error in model stg_balls ... permission denied for schema analytics`; the next models were upstream_failed.
- Transform user: `OK created sql view model analytics.stg_balls`, `... table model analytics.batting_by_season SELECT 2959`, `... orange_cap SELECT 19`, all tests PASS.
- dbt said `Found 3 models, 5 data tests, 2 sources`, but only 3 tests had tasks. Cosmos does not render sources by default. `RenderConfig(source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS)` added the `ipl_matches` group: `source_not_null_ipl_matches_match_id` PASS, `source_unique_ipl_matches_match_id` PASS.

Orange cap, last six seasons: 2021 RD Gaikwad 635, 2022 JC Buttler 863, 2023 Shubman Gill 890, 2024 V Kohli 741, 2025 B Sai Sudharsan 759, 2026 V Suryavanshi 776.

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
