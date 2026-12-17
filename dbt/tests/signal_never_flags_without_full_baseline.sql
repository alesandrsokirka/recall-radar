-- A flag needs a full baseline; a young series must never be flagged.
select * from {{ ref('int_signal_monthly') }} where is_flagged and not has_full_baseline
