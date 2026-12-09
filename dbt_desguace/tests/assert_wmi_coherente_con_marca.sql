{{ config(severity = 'warn') }}
-- El fabricante codificado en el VIN (WMI, 3 primeros caracteres) tiene que coincidir con la
-- marca declarada. Una discrepancia sugiere VIN mal cargado o un vehículo "mellizo".
select v.vehiculo_id, v.vin, v.wmi, v.marca, w.marca as marca_segun_wmi
from {{ ref('dim_vehiculo') }} v
left join {{ ref('wmi_marcas') }} w on v.wmi = w.wmi
where v.vin_formato = 'iso'
  and (w.marca is null or w.marca <> v.marca)
