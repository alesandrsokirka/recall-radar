-- Precision: when the signal starts firing, how often does a recall follow within 12 months?
-- An alert is the first flagged month after an unflagged one. Alerts that follow a recent recall
-- are labelled "echo": owners complain more once a recall is in the news, which is not a new defect.
with as_of as (select * from {{ ref('mart_as_of') }}),
starts as (
    select *
    from (
        select s.*, lag(is_flagged) over (partition by make, model, component_group order by month) as was_flagged
        from {{ ref('int_signal_monthly') }} s
    )
    where is_flagged and not coalesce(was_flagged, false)
),
judged as (
    select
        a.make, a.model, a.component_group, a.month as alert_month, a.recent_complaints, round(a.spike_ratio, 1) as spike_ratio,
        max(case when e.report_month > a.month and e.report_month <= a.month + interval 12 month then 1 else 0 end) = 1
            as recall_followed,
        max(case when e.report_month <= a.month and e.report_month > a.month - interval 12 month then 1 else 0 end) = 1
            as is_echo,
        min(case when e.report_month > a.month then e.report_month end) as next_recall_month
    from starts a
    left join {{ ref('int_recall_events') }} e using (make, model, component_group)
    group by all
)
select j.*, j.alert_month <= as_of.as_of_month - interval 12 month as has_full_followup
from judged j, as_of
