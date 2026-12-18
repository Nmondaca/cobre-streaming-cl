-- Disponibilidad = minutos operando / minutos con datos, usando la corriente como señal de marcha
with minutos as (
    select fecha, equipo_id, operando, n_tardios
    from {{ ref('stg_sensores_1min') }}
    where sensor = 'corriente'
)

select
    fecha,
    equipo_id,
    count(*) as minutos_con_datos,
    countif(operando) as minutos_operando,
    countif(not operando) as minutos_detenido,
    safe_divide(countif(operando), count(*)) as disponibilidad,
    sum(n_tardios) as eventos_tardios
from minutos
group by fecha, equipo_id
