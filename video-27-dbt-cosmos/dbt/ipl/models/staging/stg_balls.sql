-- one row per ball, with the season it belongs to
select m.season, d.match_id, d.innings, d.over_no, d.ball_no, d.batter, d.runs_batter
from {{ source('ipl', 'deliveries') }} d
join {{ source('ipl', 'matches') }} m using (match_id)
