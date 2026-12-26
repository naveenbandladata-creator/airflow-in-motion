select batter, sum(runs) as runs
from {{ ref('stg_batting') }}
group by batter
order by runs desc
