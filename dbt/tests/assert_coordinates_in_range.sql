-- test propio: ninguna detección puede tener coordenadas imposibles
-- (si devuelve filas, el test falla y muestra cuáles son)
select detection_id, latitude, longitude
from {{ ref('stg_firms_detections') }}
where latitude not between -90 and 90
   or longitude not between -180 and 180
