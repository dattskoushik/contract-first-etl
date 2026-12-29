{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

select
    s.event_id,
    s.account_id,
    s.event_type,
    s.status,
    s.amount_cents,
    s.currency,
    s.event_date,
    s.ingest_date,
    s.event_ts,
    s.updated_at
from {{ ref('stg_events') }} as s
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} as t
    where t.event_id = s.event_id
      and t.updated_at > s.updated_at
)
{% endif %}
order by s.event_date, s.event_id
