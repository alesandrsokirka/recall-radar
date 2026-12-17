-- One row per recall campaign x make x model x model year x component, vehicles only.
select
    cast(record_id as bigint)                           as recall_row_id,
    upper(trim(campno))                                 as campaign_id,
    upper(trim(maketxt))                                as make,
    upper(trim(modeltxt))                               as model,
    try_cast(nullif(yeartxt, '9999') as integer)        as model_year,
    upper(trim(compname))                               as component,
    upper(trim(split_part(compname, ':', 1)))           as component_group,
    upper(trim(mfgname))                                as manufacturer,
    try_strptime(rcdate, '%Y%m%d')::date                as report_date,
    try_cast(potaff as bigint)                          as units_affected,
    upper(trim(influenced_by))                          as initiated_by,
    desc_defect                                         as defect_summary,
    lower(do_not_drive) = 'yes'                         as do_not_drive,
    lower(park_outside) = 'yes'                         as park_outside
from {{ source('raw', 'recalls_post_2010') }}
where upper(trim(rcltypecd)) = 'V'
  and try_strptime(rcdate, '%Y%m%d') is not null
  and trim(maketxt) <> '' and trim(modeltxt) <> ''
