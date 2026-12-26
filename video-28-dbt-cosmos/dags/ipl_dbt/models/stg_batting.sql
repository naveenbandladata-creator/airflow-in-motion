select match_date, batter, team, runs
from {{ source('ipl', 'batting') }}
where runs is not null
