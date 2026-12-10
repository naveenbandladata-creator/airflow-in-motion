# Episode 15 (Phase 2, Ep 4): Dynamic task mapping

One task, one copy per IPL season, made when the run starts. Needs the `matches` and `deliveries` tables (Episodes 7 and 12).

## Files
- `dags/ipl_season_stats.py`: `list_seasons` returns the seasons, `summarize.partial(top_n=1).expand(season=...)` makes one copy per season, `champions` gets every result as one list. `map_index_template` names each copy by its season. Param `from_year`.
- `dags/ipl_map_cross.py`: `expand` over two lists makes every combination (2 x 2 = 4 copies).
- `mistakes/ipl_map_mistake.py`: a plain value inside `expand` (the dag does not load).
- `proof/results.txt`: what happened in each real run.

## Remember
- `expand(...)`: every argument must be a list (or the output of a task that returns one).
- `partial(...)`: values that are the same for every copy.
- Two lists in `expand`: every combination, not pairs side by side.
- An empty list makes zero copies: the mapped task and the tasks after it are skipped, and the run still says success.
- Limits in our setup: `max_map_length` 1024 copies per expand, `max_active_tasks_per_dag` 16 running at once.

Try it: trigger `ipl_season_stats` with `from_year` 2020, or 2030 to see the empty list.
