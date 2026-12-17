-- The dense month spine must not invent or lose complaints for series it tracks.
with spine_total as (select sum(complaints) as n from {{ ref('int_signal_monthly') }}),
tracked as (
    select sum(m.complaints) as n
    from {{ ref('int_complaints_monthly') }} m
    where exists (select 1 from {{ ref('int_signal_monthly') }} s
                  where s.make = m.make and s.model = m.model and s.component_group = m.component_group)
)
select spine_total.n as spine_n, tracked.n as tracked_n from spine_total, tracked where spine_total.n <> tracked.n
