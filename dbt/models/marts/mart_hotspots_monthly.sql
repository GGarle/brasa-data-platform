-- dónde se quema más cada mes: ranking de celdas por cantidad de focos de incendio

with monthly as (

    select
        dates.year_month,
        detections.cell_id,
        count(*) as detections,
        count(distinct detections.date_day) as days_with_detections,
        cast(sum(detections.frp_mw) as decimal(14, 2)) as total_frp_mw
    from {{ ref('fct_fire_detections') }} as detections
    inner join {{ ref('dim_date') }} as dates
        on dates.date_day = detections.date_day
    inner join {{ ref('dim_heat_source') }} as sources
        on sources.heat_source_id = detections.heat_source_id
    -- solo incendios: volcanes e industria arden todo el año y taparían el ranking;
    -- el NRT no trae tipo, así que sus focos se cuentan (is_fire nulo)
    where coalesce(sources.is_fire, true)
    group by 1, 2

)

select
    monthly.year_month,
    rank() over (partition by monthly.year_month order by monthly.detections desc) as rank_in_month,
    monthly.cell_id,
    cells.cell_label,
    cells.lat_center,
    cells.lon_center,
    monthly.detections,
    monthly.days_with_detections,
    monthly.total_frp_mw
from monthly
inner join {{ ref('dim_grid_cell') }} as cells
    on cells.cell_id = monthly.cell_id
