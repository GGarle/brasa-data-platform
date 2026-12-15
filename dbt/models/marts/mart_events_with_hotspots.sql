-- para cada incendio reportado en EONET: cuántos focos de FIRMS hubo en su celda
-- en los días en que el evento informó una posición

with event_days as (

    -- un evento puede informar más de una posición por día; alcanza con un par celda y día
    select distinct
        event_id,
        event_date,
        {{ grid_cell_id('latitude', 'longitude') }} as cell_id
    from {{ ref('stg_eonet_events') }}
    where category_id = 'wildfires'

),

matches as (

    select
        event_days.event_id,
        event_days.event_date,
        detections.detection_id,
        detections.frp_mw
    from event_days
    left join {{ ref('fct_fire_detections') }} as detections
        on detections.cell_id = event_days.cell_id
        and detections.date_day = event_days.event_date

)

select
    events.event_id,
    events.title,
    events.is_open,
    events.magnitude_value as area_ha,
    count(distinct matches.event_date) as days_reported,
    count(matches.detection_id) as firms_detections,
    cast(sum(matches.frp_mw) as decimal(14, 2)) as total_frp_mw  -- decimal: sin colas de float
from {{ ref('dim_event') }} as events
inner join matches
    on matches.event_id = events.event_id
group by 1, 2, 3, 4
