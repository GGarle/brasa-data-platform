-- dimensión de satélites: una fila por sensor, con el satélite, el instrumento y su contexto

with sensors as (

    select
        sensor,
        -- FIRMS repite estos datos en cada detección; alcanza con uno por sensor
        max(satellite) as satellite_code,
        max(instrument) as instrument
    from {{ ref('stg_firms_detections') }}
    group by sensor

)

select
    sensor,
    satellite_code,
    instrument,
    case sensor
        when 'NOAA20' then 'NOAA-20 (JPSS-1)'
        when 'NOAA21' then 'NOAA-21 (JPSS-2)'
    end as satellite_name,
    case sensor
        when 'NOAA20' then 2017
        when 'NOAA21' then 2022
    end as launch_year
from sensors
