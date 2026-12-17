-- The last complete month in the data. The current month is still filling up, so it is never judged.
select
    (date_trunc('month', max(received_date)) - interval 1 month)::date as as_of_month,
    max(received_date)                                               as latest_complaint_date,
    min(date_trunc('month', received_date))::date                    as first_month
from {{ ref('stg_complaints') }}
