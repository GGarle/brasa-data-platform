-- el total de detecciones del mart tiene que coincidir con staging: si devuelve una fila, falla

with mart as (

    select sum(detections) as total from {{ ref('mart_detections_daily') }}

),

staging as (

    select count(*) as total from {{ ref('stg_firms_detections') }}

)

select
    mart.total as mart_total,
    staging.total as staging_total
from mart
cross join staging
where mart.total <> staging.total
