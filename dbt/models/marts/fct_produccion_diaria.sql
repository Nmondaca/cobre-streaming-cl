-- Valor producido estimado por día:
--   toneladas       = Σ (flujo promedio del minuto en t/h ÷ 60) en la correa de producción
--   cobre fino (lb) = toneladas × ley × recuperación × 2.204,62 lb/t
--   valor (USD)     = cobre fino × último precio del cobre publicado a esa fecha (P1)
-- La ley varía por día de forma determinista (±10 % en torno a la media) para simular la mezcla.
with parametros as (
    select * from {{ ref('parametros_faena') }}
),

toneladas as (
    select
        s.fecha,
        sum(s.promedio / 60) as toneladas,
        count(*) as minutos_con_datos
    from {{ ref('stg_sensores_1min') }} as s
    inner join parametros as p on s.equipo_id = p.equipo_produccion
    where s.sensor = 'flujo'
    group by s.fecha
),

con_ley as (
    select
        t.fecha,
        t.toneladas,
        t.minutos_con_datos,
        p.ley_media_cu_pct
        * (0.9 + 0.2 * mod(abs(farm_fingerprint(cast(t.fecha as string))), 1000) / 1000)
            as ley_cu_pct,
        p.recuperacion_pct
    from toneladas as t
    cross join parametros as p
),

con_precio as (
    -- Join "as of": el último precio con fecha <= día de producción
    select
        l.*,
        c.precio_usd_lb,
        c.fecha as fecha_precio
    from con_ley as l
    left join {{ ref('stg_precio_cobre') }} as c
        on c.fecha <= l.fecha
        and c.fecha >= date_sub(l.fecha, interval {{ var('dias_arrastre_precio') }} day)
    qualify row_number() over (partition by l.fecha order by c.fecha desc) = 1
)

select
    fecha,
    toneladas,
    minutos_con_datos,
    ley_cu_pct,
    recuperacion_pct,
    toneladas * ley_cu_pct / 100 * recuperacion_pct / 100 * 2204.62 as cobre_fino_lb,
    precio_usd_lb,
    fecha_precio,
    toneladas * ley_cu_pct / 100 * recuperacion_pct / 100 * 2204.62 * precio_usd_lb
        as valor_producido_usd
from con_precio
