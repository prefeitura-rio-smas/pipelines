with recepcao as (
    {{ ids_profissionais_recepcao_prontuario() }}
)

select
    h.* replace (
        {{ classificar_atendimentos_prontuario('h.atendimentos', 'r.ids') }} as atendimentos
    )
from {{ ref('int_resumo') }} as h
cross join recepcao as r
