-- compara septiembre de 2025 con septiembre de 2026 en el Amazonas, para contrastar con lo
-- que informó el INPE (focos casi cuadruplicados, Apuí y Novo Aripuanã, fuego cerca de Manaus)
-- reemplazar <schema> por el schema propio antes de correrla

select
    case
        when g.lat_min = -4 and g.lon_min in (-60, -59) then 'Manaus (celdas 4 y 10)'
        when g.lat_min = -7 and g.lon_min = -60 then 'Apuí / Novo Aripuanã (celda 1)'
        else 'Amazonas aprox.'
    end as zona,
    sum(case when extract(year from f.date_day) = 2025 then 1 else 0 end) as sep_2025,
    sum(case when extract(year from f.date_day) = 2026 then 1 else 0 end) as sep_2026
from "<schema>".fct_fire_detections f
join "<schema>".dim_grid_cell g on g.cell_id = f.cell_id
-- sin filtrar por is_fire: los días cargados con NRT no traen tipo y la comparación se torcería
where extract(month from f.date_day) = 9
  and g.lat_min between -10 and 1
  and g.lon_min between -70 and -57
group by 1
order by 1;
