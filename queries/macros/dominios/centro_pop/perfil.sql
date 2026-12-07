{% macro perfil(registros, atendimentos, usuarios) %}
with encaminhamentos_historicos as (
    select
        r.id_usuario,
        r.tipo_registro,
        array_agg(distinct concat(trim(e.label), ': ', trim(e.valor)) order by concat(trim(e.label), ': ', trim(e.valor))) as valores
    from {{ registros }} as r, unnest(r.encaminhamentos) as e
    where
        r.tipo_registro in ('pai', 'atendimento_social')
        and nullif(trim(e.label), '') is not null and nullif(trim(e.valor), '') is not null
    group by r.id_usuario, r.tipo_registro
),

ultimos as (
    -- Selecionar a ocorrência inteira antes de projetar respostas, inclusive vazias.
    select * from {{ registros }}
    where tipo_registro in ({% for assunto in assuntos_perfil_centro_pop() %}'{{ assunto }}'{% if not loop.last %}, {% endif %}{% endfor %})
    qualify row_number() over (
        partition by id_usuario, tipo_registro
        order by data_ocorrencia desc nulls last, data_registro desc nulls last, data_resposta desc nulls last, id_registro desc
    ) = 1
),

unidades_atendimento as (
    select
        p.id_usuario,
        array_agg(
            distinct nullif(trim(a.nome_unidade), '') ignore nulls
            order by nullif(trim(a.nome_unidade), '')
        ) as unidades_atendimento
    from {{ atendimentos }} as p, unnest(p.atendimentos) as a
    inner join {{ usuarios }} as u on p.id_usuario = u.id_usuario
    where a.tipo_servico = 'centro_pop'
    group by p.id_usuario
),

usuarios as (
    select id_usuario from ultimos
    union distinct
    select id_usuario from unidades_atendimento
)

select
    u.id_usuario,
    coalesce(unidades.unidades_atendimento, []) as unidades_atendimento,
    if(pai.id_registro is not null, 'Sim', '') as possui_registro_pai
    {% for assunto, campos in assuntos_perfil_centro_pop().items() %}
        , {{ assunto }}.data_ocorrencia as data_ocorrencia_{{ assunto }},
        {{ assunto }}.origem_data_ocorrencia as origem_data_ocorrencia_{{ assunto }},
        {{ assunto }}.situacao_data_ocorrencia as situacao_data_ocorrencia_{{ assunto }},
        {{ assunto }}.data_registro as data_registro_{{ assunto }},
        {{ assunto }}.data_resposta as data_resposta_{{ assunto }}
{% for campo in campos %}
            , {% if campo == 'encaminhamentos' %}
                coalesce(enc_{{ assunto }}.valores, [])
            {% elif campo == 'demandas' %}coalesce({{ assunto }}.{{ campo }}, [])
            {% elif tipos_campos_centro_pop()[campo] == 'DATE' %}{{ assunto }}.{{ campo }}
            {% else %}coalesce({{ assunto }}.{{ campo }}, ''){% endif %} as {{ nome_campo_perfil_centro_pop(assunto, campo) }}
{% endfor %}
{% endfor %}
    , atendimento_social.empregabilidade_imediata
    , atendimento_social.capacidade_habilidades
    , atendimento_social.interesse_curso
from usuarios as u
left join unidades_atendimento as unidades on u.id_usuario = unidades.id_usuario
{% for assunto in assuntos_perfil_centro_pop() %}
    left join ultimos as {{ assunto }} on u.id_usuario = {{ assunto }}.id_usuario and {{ assunto }}.tipo_registro = '{{ assunto }}'
{% endfor %}

left join encaminhamentos_historicos as enc_pai on u.id_usuario = enc_pai.id_usuario and enc_pai.tipo_registro = 'pai'
left join encaminhamentos_historicos as enc_atendimento_social on u.id_usuario = enc_atendimento_social.id_usuario and enc_atendimento_social.tipo_registro = 'atendimento_social'

{% endmacro %}
