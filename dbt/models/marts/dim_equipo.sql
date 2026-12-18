select
    e.equipo_id,
    e.tipo_equipo,
    e.area,
    e.capacidad_tph,
    e.es_equipo_produccion,
    array_agg(
        struct(r.sensor, r.unidad, r.media, r.min_normal, r.max_normal)
        order by r.sensor
    ) as sensores
from {{ ref('equipos') }} as e
inner join {{ ref('rangos_sensor') }} as r on e.equipo_id = r.equipo_id
group by 1, 2, 3, 4, 5
