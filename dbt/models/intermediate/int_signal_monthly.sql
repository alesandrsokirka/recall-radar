-- The signal, month by month, for every series with enough history to judge.
-- recent  = complaints in the last {{ var('recent_months') }} months (including this one)
-- baseline = average complaints per {{ var('recent_months') }} months over the {{ var('baseline_months') }} months before that
-- Months with no complaints are real zeros, so every series gets a dense month spine first.
{% set r = var('recent_months') %}
{% set b = var('baseline_months') %}
with bounds as (
    select min(month) as first_month, max(month) as last_month from {{ ref('int_complaints_monthly') }}
),
series as (
    select make, model, component_group
    from {{ ref('int_complaints_monthly') }}
    group by all
    having sum(complaints) >= {{ var('min_recent_complaints') }}
),
spine as (
    select s.make, s.model, s.component_group, m.month::date as month
    from series s
    cross join (select unnest(generate_series(first_month, last_month, interval 1 month)) as month from bounds) m
),
dense as (
    select
        spine.*,
        coalesce(c.complaints, 0)           as complaints,
        coalesce(c.crash_complaints, 0)     as crash_complaints,
        coalesce(c.fire_complaints, 0)      as fire_complaints,
        coalesce(c.injury_complaints, 0)    as injury_complaints
    from spine
    left join {{ ref('int_complaints_monthly') }} c using (make, model, component_group, month)
),
windowed as (
    select
        *,
        sum(complaints) over w_recent                       as recent_complaints,
        sum(crash_complaints + fire_complaints + injury_complaints) over w_recent as recent_severe,
        sum(complaints) over w_base                         as baseline_total,
        count(*) over w_base                                as baseline_months_seen
    from dense
    window
        w_recent as (partition by make, model, component_group order by month
                     rows between {{ r - 1 }} preceding and current row),
        w_base   as (partition by make, model, component_group order by month
                     rows between {{ r + b - 1 }} preceding and {{ r }} preceding)
)
select
    *,
    baseline_total * {{ r }}.0 / {{ b }}        as baseline_per_window,
    -- +1 keeps brand-new problems (baseline 0) finite and damps tiny baselines
    recent_complaints / (baseline_total * {{ r }}.0 / {{ b }} + 1)   as spike_ratio,
    baseline_months_seen = {{ b }}              as has_full_baseline,
    baseline_months_seen = {{ b }}
        and recent_complaints >= {{ var('min_recent_complaints') }}
        and recent_complaints / (baseline_total * {{ r }}.0 / {{ b }} + 1) >= {{ var('spike_ratio') }}  as is_flagged
from windowed
