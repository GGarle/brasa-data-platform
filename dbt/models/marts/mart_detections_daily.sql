-- resumen diario por sensor: cuántos focos hubo y con cuánta energía

with detections as (

    select * from {{ ref('stg_firms_detections') }}

)

select
    acq_date,  -- día UTC de la detección
    sensor,
    count(*) as detections,
    sum(case when day_night = 'day' then 1 else 0 end) as day_detections,
    sum(case when day_night = 'night' then 1 else 0 end) as night_detections,
    sum(case when confidence = 'high' then 1 else 0 end) as high_confidence_detections,
    -- redondeo a 2 decimales: el float deja colas como 183902.6999999998
    round(sum(frp_mw), 2) as total_frp_mw,
    round(avg(frp_mw), 2) as avg_frp_mw,
    max(frp_mw) as max_frp_mw
from detections
group by acq_date, sensor
