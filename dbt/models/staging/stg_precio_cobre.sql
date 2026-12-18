select
    fecha,
    valor as precio_usd_lb,
    fuente
from {{ source('p1', 'fct_indicadores_diarios') }}
where indicador_id = 'cobre'
