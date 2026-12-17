-- Sensitivity: of past recalls that owners had complained about, how many did the signal flag first?
-- Only recalls late enough to have a full baseline, and with at least a handful of prior complaints
-- (a signal built on complaints cannot see a defect nobody complained about).
{% set look = var('backtest_lookback_months') %}
with as_of as (select * from {{ ref('mart_as_of') }}),
recalls as (
    select e.*
    from {{ ref('int_recall_events') }} e, as_of
    where e.report_month >= as_of.first_month + interval {{ var('recent_months') + var('baseline_months') + 1 }} month
      and e.report_month <= as_of.as_of_month
),
joined as (
    select
        r.campaign_id, r.make, r.model, r.component_group, r.report_date, r.report_month, r.units_affected,
        sum(case when s.month < r.report_month and s.month >= r.report_month - interval {{ look }} month
                 then s.complaints else 0 end)                              as complaints_before,
        min(case when s.is_flagged and s.month < r.report_month
                  and s.month >= r.report_month - interval {{ look }} month then s.month end) as first_flag_month
    from recalls r
    join {{ ref('int_signal_monthly') }} s using (make, model, component_group)
    group by all
)
select
    *,
    first_flag_month is not null                                   as flagged_before,
    date_diff('month', first_flag_month, report_month)             as lead_months
from joined
where complaints_before >= 10
