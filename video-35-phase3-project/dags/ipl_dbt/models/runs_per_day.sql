select match_date, sum(runs) as runs
from {{ ref('stg_batting') }}
group by match_date
