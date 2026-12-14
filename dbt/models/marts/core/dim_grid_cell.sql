-- dimensión de celdas: Sudamérica dividida en una grilla de 1° × 1° (~110 km de lado en el ecuador)
-- una fila por cada celda que tuvo al menos una detección

with cells as (

    select distinct
        floor(latitude) as lat_min,
        floor(longitude) as lon_min
    from {{ ref('stg_firms_detections') }}

)

select
    {{ grid_cell_id('lat_min', 'lon_min') }} as cell_id,
    cast(lat_min as integer) as lat_min,
    cast(lon_min as integer) as lon_min,
    lat_min + 0.5 as lat_center,
    lon_min + 0.5 as lon_center,
    -- etiqueta legible: la esquina sudoeste de la celda
    cast(cast(lat_min as integer) as varchar) || ', '
        || cast(cast(lon_min as integer) as varchar) as cell_label
from cells
