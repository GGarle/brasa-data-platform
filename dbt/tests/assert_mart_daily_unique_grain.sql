-- el mart tiene que tener una sola fila por día y sensor: si devuelve filas, falla

select
    acq_date,
    sensor,
    count(*) as rows_per_grain
from {{ ref('mart_detections_daily') }}
group by acq_date, sensor
having count(*) > 1
