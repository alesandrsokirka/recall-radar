-- Reconciliation across layers: every raw vehicle complaint row with a valid received date
-- must arrive in staging exactly once. Returns rows (and fails) when counts differ.
with raw_rows as (
    select count(distinct cmplid) as n
    from (
        select * from {{ source('raw', 'complaints_2020_2024') }}
        union all
        select * from {{ source('raw', 'complaints_2025_2026') }}
    )
    where upper(trim(prod_type)) = 'V' and try_strptime(ldate, '%Y%m%d') is not null
      and trim(maketxt) <> '' and trim(modeltxt) <> ''
),
staged as (select count(*) as n from {{ ref('stg_complaints') }})
select raw_rows.n as raw_n, staged.n as staged_n from raw_rows, staged where raw_rows.n <> staged.n
