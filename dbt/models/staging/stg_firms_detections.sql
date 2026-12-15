-- staging de eventos EONET: fechas como timestamp UTC, nombres claros y sin duplicados

with source as (

    select * from {{ source('eonet', 'raw_eonet_events') }}

),

typed as (

    select
        event_id,
        title,
        category_id,
        category_title,
        sources,
        -- EONET usa ISO 8601 con Z (2026-11-27T19:00:00Z); se pasa a timestamp UTC
        cast(replace(replace(geometry_date, 'T', ' '), 'Z', '') as timestamp) as geometry_ts_utc,
        cast(replace(replace(closed_at, 'T', ' '), 'Z', '') as timestamp) as closed_ts_utc,
        geometry_type,
        latitude,
        longitude,
        magnitude_value,
        magnitude_unit,
        _requested_date as requested_date,
        _ingested_at as ingested_at
    from source

),

deduplicated as (

    -- si la misma geometría llegara dos veces, queda la carga más reciente
    select
        *,
        row_number() over (
            partition by event_id, geometry_ts_utc
            order by ingested_at desc
        ) as row_num
    from typed

)

select
    -- clave: un evento puede tener varias geometrías en el mismo día, a distintas horas
    md5(event_id || '|' || cast(geometry_ts_utc as varchar)) as event_geometry_id,
    event_id,
    title,
    category_id,
    category_title,
    sources,
    geometry_ts_utc,
    cast(geometry_ts_utc as date) as event_date,
    geometry_type,
    latitude,
    longitude,
    magnitude_value,
    magnitude_unit,
    closed_ts_utc,
    -- estado al momento de la carga; la historia de cada evento la guarda el snapshot SCD2
    closed_ts_utc is null as is_open,
    requested_date,
    ingested_at
from deduplicated
where row_num = 1
