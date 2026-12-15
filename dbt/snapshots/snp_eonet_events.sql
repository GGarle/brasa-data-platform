{% snapshot snp_eonet_events %}

{{
    config(
        unique_key='event_id',
        strategy='check',
        check_cols=['closed_ts_utc', 'last_geometry_ts_utc', 'geometries', 'magnitude_value'],
    )
}}

-- estado de cada evento en cada carga: una fila por evento, con su última geometría
-- si alguna de las columnas de check_cols cambia, dbt cierra la versión vieja y abre una nueva

with ranked as (

    select
        *,
        row_number() over (partition by event_id order by geometry_ts_utc desc) as row_num,
        count(*) over (partition by event_id) as geometries
    from {{ ref('stg_eonet_events') }}

)

select
    event_id,
    title,
    category_id,
    category_title,
    sources,
    closed_ts_utc,
    geometry_ts_utc as last_geometry_ts_utc,
    latitude as last_latitude,
    longitude as last_longitude,
    magnitude_value,
    magnitude_unit,
    geometries
from ranked
where row_num = 1

{% endsnapshot %}
