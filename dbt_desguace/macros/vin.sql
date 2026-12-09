{#
  Dígito de control del VIN (posición 9) con la transliteración y los pesos de
  ISO 3779 / 49 CFR 565. Es obligatorio en Norteamérica; en Argentina y la UE no
  siempre se usa, por eso el test que lo valida es severity: warn.
#}
{% macro vin_check_digit(col) -%}
['0','1','2','3','4','5','6','7','8','9','X'][
    cast(1 + list_sum(list_transform(range(1, 18), lambda i:
        MAP {
            '0':0,'1':1,'2':2,'3':3,'4':4,'5':5,'6':6,'7':7,'8':8,'9':9,
            'A':1,'B':2,'C':3,'D':4,'E':5,'F':6,'G':7,'H':8,
            'J':1,'K':2,'L':3,'M':4,'N':5,'P':7,'R':9,
            'S':2,'T':3,'U':4,'V':5,'W':6,'X':7,'Y':8,'Z':9
        }[substr({{ col }}, i, 1)]
        * [8,7,6,5,4,3,2,10,0,9,8,7,6,5,4,3,2][i]
    )) % 11 as bigint)
]
{%- endmacro %}
