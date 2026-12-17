-- One row per recall campaign x vehicle line x component group: when it was reported and how big it was.
select
    campaign_id,
    make,
    model,
    component_group,
    min(report_date)                    as report_date,
    date_trunc('month', min(report_date))::date as report_month,
    max(units_affected)                 as units_affected,
    min(model_year)                     as first_model_year,
    max(model_year)                     as last_model_year,
    bool_or(do_not_drive)               as do_not_drive,
    any_value(defect_summary)           as defect_summary
from {{ ref('stg_recalls') }}
group by all
