-- Complaints per vehicle line and component group, per month received.
-- A complaint naming two parts of the same group counts once.
select
    make,
    model,
    component_group,
    date_trunc('month', received_date)::date    as month,
    count(distinct complaint_id)                as complaints,
    count(distinct case when is_crash then complaint_id end)  as crash_complaints,
    count(distinct case when is_fire then complaint_id end)   as fire_complaints,
    count(distinct case when injured > 0 or deaths > 0 then complaint_id end) as injury_complaints
from {{ ref('stg_complaints') }}
group by all
