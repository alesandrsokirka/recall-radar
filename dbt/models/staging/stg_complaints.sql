-- One row per complaint x component. NHTSA repeats a complaint (odino) once per component named in it.
with unioned as (
    select * from {{ source('raw', 'complaints_2020_2024') }}
    union all
    select * from {{ source('raw', 'complaints_2025_2026') }}
),
typed as (
    select
        cast(cmplid as bigint)                              as complaint_row_id,
        cast(odino as bigint)                               as complaint_id,
        upper(trim(maketxt))                                as make,
        upper(trim(modeltxt))                               as model,
        try_cast(nullif(yeartxt, '9999') as integer)        as model_year,
        upper(trim(mfr_name))                               as manufacturer,
        upper(trim(compdesc))                               as component,
        -- a handful of rows arrive with no component; NHTSA's own bucket for that is UNKNOWN OR OTHER
        coalesce(nullif(upper(trim(split_part(compdesc, ':', 1))), ''), 'UNKNOWN OR OTHER') as component_group,
        try_strptime(ldate, '%Y%m%d')::date                 as received_date,
        try_strptime(faildate, '%Y%m%d')::date              as incident_date,
        crash = 'Y'                                         as is_crash,
        fire = 'Y'                                          as is_fire,
        coalesce(try_cast(injured as integer), 0)           as injured,
        coalesce(try_cast(deaths as integer), 0)            as deaths,
        try_cast(miles as integer)                          as miles,
        upper(trim(prod_type))                              as product_type,
        nullif(upper(trim(state)), '')                      as consumer_state,
        cdescr                                              as description,
        _source_file,
        _loaded_at
    from unioned
)
select *
from typed
where received_date is not null
  and make <> '' and model <> ''
  and product_type = 'V'            -- vehicles only (not tires, child seats or equipment)
-- the two files do not overlap, but a re-issued file must never double count
qualify row_number() over (partition by complaint_row_id order by _loaded_at desc) = 1
