-- dimensión de eventos: la versión vigente de cada evento EONET, tomada del snapshot SCD2

select
    event_id,
    title,
    category_id,
    category_title,
    sources,
    closed_ts_utc,
    closed_ts_utc is null as is_open,
    last_geometry_ts_utc,
    last_latitude,
    last_longitude,
    magnitude_value,
    magnitude_unit,
    geometries,
    dbt_valid_from as valid_from  -- desde cuándo rige esta versión del evento
from {{ ref('snp_eonet_events') }}
where dbt_valid_to is null  -- la versión vigente es la que todavía no tiene fecha de cierre
