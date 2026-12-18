-- Agregados por minuto con el estado del equipo: bajo el mínimo normal se considera detenido
select
    a.ventana_inicio,
    date(a.ventana_inicio, 'America/Santiago') as fecha,
    a.equipo_id,
    a.sensor,
    a.n_eventos,
    a.n_tardios,
    a.promedio,
    a.minimo,
    a.maximo,
    r.unidad,
    a.promedio >= r.min_normal as operando
from {{ source('mineria', 'v_agg_sensores_1min') }} as a
inner join {{ ref('rangos_sensor') }} as r
    on a.equipo_id = r.equipo_id and a.sensor = r.sensor
