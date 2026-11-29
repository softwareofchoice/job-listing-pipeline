-- int_board_health must have exactly one row per (source, company_slug).
select source, company_slug, count(*) as n
from {{ ref('int_board_health') }}
group by all
having count(*) > 1
