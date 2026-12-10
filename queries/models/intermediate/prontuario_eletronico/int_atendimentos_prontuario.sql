with selecionados as (
    {{ agrupar_atendimentos() }}
),

recepcao as (
    {{ ids_profissionais_recepcao_prontuario() }}
)

select
    s.id_usuario,
    {{ classificar_atendimentos_prontuario('s.atendimentos', 'r.ids') }} as atendimentos
from selecionados as s
cross join recepcao as r
