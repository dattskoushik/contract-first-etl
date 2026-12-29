{{ config(materialized='view') }}

with raw_staged as (
    select
        event_id,
        account_id,
        event_type,
        status,
        amount_cents,
        currency,
        source_event_date as event_date,
        cast(event_date as date) as ingest_date,
        event_ts,
        updated_at
    from read_parquet(
        '{{ env_var("LAKEHOUSE_DATA_DIR", "../data") }}/staged/event_date=*/part-000.parquet',
        hive_partitioning = true
    )
    {% if var('target_ingest_date', '') != '' %}
    where event_date = cast('{{ var("target_ingest_date") }}' as date)
    {% endif %}
),
deduplicated as (
    select
        event_id,
        account_id,
        event_type,
        status,
        amount_cents,
        currency,
        event_date,
        ingest_date,
        event_ts,
        updated_at
    from raw_staged
    qualify row_number() over (
        partition by event_id
        order by
            updated_at desc,
            ingest_date desc,
            event_ts desc,
            amount_cents desc,
            status asc,
            event_type asc
    ) = 1
)

select * from deduplicated
