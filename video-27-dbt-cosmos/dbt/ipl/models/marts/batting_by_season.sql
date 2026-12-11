select season, batter,
       sum(runs_batter)                         as runs,
       count(*) filter (where runs_batter = 4)  as fours,
       count(*) filter (where runs_batter = 6)  as sixes
from {{ ref('stg_balls') }}
group by season, batter
