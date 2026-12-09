-- Una pieza física se vende una sola vez: si la fuente reenvía una venta, queda la primera.
select
    codigo_pieza,
    factura,
    cast(precio_usd as decimal(12, 2))                    as precio_venta_usd,
    cast(fecha_venta as date)                             as fecha_venta
from {{ source('raw', 'desarmadero_ventas') }}
qualify row_number() over (partition by codigo_pieza order by fecha_venta, factura) = 1
