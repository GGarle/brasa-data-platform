-- staging de detecciones FIRMS: tipos finales, timestamp UTC, nombres claros y sin duplicados

with source as (

    select * from {{ source('firms', 'raw_firms_detections') }}

),

typed as (

    select
        sensor,
        satellite,
        instrument,
        latitude,
        longitude,
        -- acq_time viene como HHMM sin ceros adelante (321 = 03:21), se rellena antes de convertir
        to_timestamp(acq_date || ' ' || lpad(acq_time, 4, '0'), 'YYYY-MM-DD HH24MI') as acq_ts_utc,
        cast(acq_date as date) as acq_date,
        bright_ti4 as brightness_ti4_k,
        bright_ti5 as brightness_ti5_k,
        frp as frp_mw,
        scan,
        track,
        case confidence
            when 'l' then 'low'
            when 'n' then 'nominal'
            when 'h' then 'high'
        end as confidence,
        case daynight
            when 'D' then 'day'
            when 'N' then 'night'
        end as day_night,
        type as detection_type,  -- solo SP: 0 vegetación, 1 volcán, 2 fuente estática, 3 offshore
        version,
        _source_product as source_product,
        case when _source_product like '%_SP' then 'SP' else 'NRT' end as processing,
        _requested_date as requested_date,
        _ingested_at as ingested_at
    from source

),

deduplicated as (

    -- defensa extra: si la misma detección llegara dos veces, queda la carga más reciente
    select
        *,
        row_number() over (
            partition by sensor, acq_ts_utc, latitude, longitude
            order by ingested_at desc
        ) as row_num
    from typed

)

select
    -- clave de la detección: mismo sensor, momento y punto = misma detección
    md5(
        sensor || '|' || cast(acq_ts_utc as varchar) || '|'
        || cast(latitude as varchar) || '|' || cast(longitude as varchar)
    ) as detection_id,
    sensor,
    satellite,
    instrument,
    processing,
    source_product,
    acq_ts_utc,
    acq_date,
    latitude,
    longitude,
    brightness_ti4_k,
    brightness_ti5_k,
    frp_mw,
    scan,
    track,
    confidence,
    day_night,
    detection_type,
    version,
    requested_date,
    ingested_at
from deduplicated
where row_num = 1
