-- the top run scorer of every season
select season, batter, runs
from (
  select *, rank() over (partition by season order by runs desc) as rnk
  from {{ ref('batting_by_season') }}
) ranked
where rnk = 1
