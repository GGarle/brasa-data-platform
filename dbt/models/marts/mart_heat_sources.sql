-- dónde hay incendios, volcanes o industria: focos por celda y tipo de fuente de calor

select
    cells.cell_id,
    cells.cell_label,
    cells.lat_center,
    cells.lon_center,
    sources.heat_source,
    sources.is_fire,
    count(*) as detections,
    count(distinct detections.date_day) as days_with_detections,
    cast(sum(detections.frp_mw) as decimal(14, 2)) as total_frp_mw  -- decimal: sin colas de float
from {{ ref('fct_fire_detections') }} as detections
inner join {{ ref('dim_grid_cell') }} as cells
    on cells.cell_id = detections.cell_id
inner join {{ ref('dim_heat_source') }} as sources
    on sources.heat_source_id = detections.heat_source_id
group by 1, 2, 3, 4, 5, 6
