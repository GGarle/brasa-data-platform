-- hechos: una fila por detección, con sus medidas y las claves a cada dimensión

with detections as (

    select * from {{ ref('stg_firms_detections') }}

)

select
    detection_id,
    -- claves a las dimensiones
    acq_date as date_day,
    sensor,
    -- el NRT no trae tipo: apunta al miembro "sin clasificar" para no perderse en los joins
    coalesce(detection_type, -1) as heat_source_id,
    {{ grid_cell_id('latitude', 'longitude') }} as cell_id,
    -- contexto de la detección
    acq_ts_utc,
    latitude,
    longitude,
    confidence,
    day_night,
    processing,
    -- medidas
    frp_mw,
    brightness_ti4_k,
    brightness_ti5_k
from detections
