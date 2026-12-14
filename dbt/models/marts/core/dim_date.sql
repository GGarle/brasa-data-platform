-- dimensión de fechas: una fila por cada día con detecciones, con atributos para agrupar

with days as (

    select distinct acq_date as date_day
    from {{ ref('stg_firms_detections') }}

)

select
    date_day,
    extract(year from date_day) as year,
    extract(month from date_day) as month,
    to_char(date_day, 'YYYY-MM') as year_month,
    extract(dow from date_day) as day_of_week,  -- 0 domingo ... 6 sábado
    -- estaciones del hemisferio sur, por mes (aproximadas, sin el día exacto del equinoccio)
    case
        when extract(month from date_day) in (12, 1, 2) then 'verano'
        when extract(month from date_day) in (3, 4, 5) then 'otoño'
        when extract(month from date_day) in (6, 7, 8) then 'invierno'
        else 'primavera'
    end as season,
    -- temporada de quemas en el sur de la Amazonía y el Cerrado: de julio a octubre
    extract(month from date_day) between 7 and 10 as is_burning_season
from days
