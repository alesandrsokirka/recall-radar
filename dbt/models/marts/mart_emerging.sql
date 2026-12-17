-- Where complaints are spiking now and no recall has been reported for that vehicle line
-- and component group in the last {{ var('recall_quiet_months') }} months.
with as_of as (select * from {{ ref('mart_as_of') }}),
flagged as (
    select s.*
    from {{ ref('int_signal_monthly') }} s, as_of
    where s.month = as_of.as_of_month and s.is_flagged
),
last_recall as (
    select make, model, component_group, max(report_date) as last_recall_date, count(distinct campaign_id) as recalls_ever
    from {{ ref('int_recall_events') }}
    group by all
),
trend as (
    select s.make, s.model, s.component_group, list(s.complaints order by s.month) as complaints_24m
    from {{ ref('int_signal_monthly') }} s, as_of
    where s.month > as_of.as_of_month - interval 24 month and s.month <= as_of.as_of_month
    group by all
)
select
    f.make, f.model, f.component_group,
    f.month                         as as_of_month,
    f.recent_complaints,
    round(f.baseline_per_window, 1) as baseline_per_window,
    round(f.spike_ratio, 1)         as spike_ratio,
    f.recent_severe,
    r.last_recall_date,
    coalesce(r.recalls_ever, 0)     as recalls_ever,
    t.complaints_24m
from flagged f
cross join as_of
left join last_recall r using (make, model, component_group)
left join trend t using (make, model, component_group)
where r.last_recall_date is null
   or r.last_recall_date < as_of.as_of_month - interval {{ var('recall_quiet_months') }} month
order by f.spike_ratio desc
