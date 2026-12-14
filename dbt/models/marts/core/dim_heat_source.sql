-- dimensión de tipos de fuente de calor, según la clasificación de FIRMS (columna type)
-- solo el producto SP clasifica cada detección; las del NRT quedan como "sin clasificar"

select
    cast(0 as integer) as heat_source_id,
    cast('vegetación' as varchar(20)) as heat_source,
    cast('presunto incendio de vegetación' as varchar(60)) as description,
    true as is_fire
union all
select 1, 'volcán', 'volcán activo', false
union all
select 2, 'fuente fija', 'industria, quema de gas u otra fuente que no se mueve', false
union all
select 3, 'offshore', 'detección sobre el mar, como plataformas petroleras', false
union all
-- miembro "desconocido": las detecciones sin tipo apuntan acá y no se pierden en los joins
select -1, 'sin clasificar', 'detección del NRT, que no trae tipo', null
