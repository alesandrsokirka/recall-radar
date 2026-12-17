-- Headline numbers for the dashboard and the README. Every figure is computed here, never typed by hand.
with as_of as (select * from {{ ref('mart_as_of') }}),
sens as (
    select
        count(*)                                            as recalls_judged,
        count(*) filter (where flagged_before)              as recalls_flagged_before,
        median(lead_months) filter (where flagged_before)   as median_lead_months
    from {{ ref('mart_backtest_recalls') }}
),
prec as (
    select
        count(*) filter (where has_full_followup and not is_echo)                       as alerts_judged,
        count(*) filter (where has_full_followup and not is_echo and recall_followed)   as alerts_followed_by_recall,
        count(*) filter (where has_full_followup and is_echo)                           as echo_alerts
    from {{ ref('mart_backtest_alerts') }}
),
base as (
    -- how often does any eligible series get a recall in a 12-month window, signal or not?
    select
        count(*) as series_judged,
        count(*) filter (where exists (
            select 1 from {{ ref('int_recall_events') }} e
            where e.make = s.make and e.model = s.model and e.component_group = s.component_group
              and e.report_month > as_of.as_of_month - interval 24 month
              and e.report_month <= as_of.as_of_month - interval 12 month)) as series_with_recall
    from (select distinct make, model, component_group from {{ ref('int_signal_monthly') }}) s, as_of
)
select
    as_of.as_of_month,
    as_of.latest_complaint_date,
    as_of.first_month,
    (select count(*) from {{ ref('stg_complaints') }})                  as complaint_rows,
    (select count(distinct complaint_id) from {{ ref('stg_complaints') }}) as complaints,
    (select count(distinct campaign_id) from {{ ref('stg_recalls') }})  as recall_campaigns,
    (select count(*) from {{ ref('mart_emerging') }})                   as emerging_now,
    sens.recalls_judged,
    sens.recalls_flagged_before,
    round(100.0 * sens.recalls_flagged_before / nullif(sens.recalls_judged, 0), 1) as sensitivity_pct,
    sens.median_lead_months,
    prec.alerts_judged,
    prec.alerts_followed_by_recall,
    round(100.0 * prec.alerts_followed_by_recall / nullif(prec.alerts_judged, 0), 1) as precision_pct,
    prec.echo_alerts,
    round(100.0 * base.series_with_recall / nullif(base.series_judged, 0), 1) as base_rate_pct
from as_of, sens, prec, base
