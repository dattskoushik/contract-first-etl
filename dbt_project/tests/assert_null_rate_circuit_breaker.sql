-- Fails the dbt run if quarantine rate or staged null rate exceeds 5% for any partition.
with quarantine_manifests as (
    select
        cast(event_date as date) as partition_date,
        cast(total_rows as double) as total_rows,
        cast(quarantined_rows as double) as quarantined_rows,
        cast(quarantined_rows as double) / nullif(cast(total_rows as double), 0.0) as quarantine_rate
    from read_json_auto(
        '{{ env_var("LAKEHOUSE_DATA_DIR", "../data") }}/quarantine/event_date=*/manifest.json',
        hive_partitioning = true
    )
    {% if var('target_ingest_date', '') != '' %}
    where event_date = cast('{{ var("target_ingest_date") }}' as date)
    {% endif %}
),
staged_nulls as (
    select
        ingest_date as partition_date,
        count(*) as staged_rows,
        sum(
            case
                when event_id is null
                    or account_id is null
                    or event_type is null
                    or status is null
                    or amount_cents is null
                    or currency is null
                    or event_date is null
                    or event_ts is null
                    or updated_at is null
                then 1
                else 0
            end
        ) / nullif(cast(count(*) as double), 0.0) as null_rate
    from {{ ref('stg_events') }}
    group by ingest_date
),
combined as (
    select
        coalesce(q.partition_date, s.partition_date) as partition_date,
        coalesce(q.quarantine_rate, 0.0) as quarantine_rate,
        coalesce(s.null_rate, 0.0) as null_rate
    from quarantine_manifests as q
    full outer join staged_nulls as s
        on q.partition_date = s.partition_date
)

select
    partition_date,
    quarantine_rate,
    null_rate
from combined
where quarantine_rate > {{ var('max_quarantine_rate', 0.05) }}
   or null_rate > {{ var('max_quarantine_rate', 0.05) }}
