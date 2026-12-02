{{ config(materialized='ephemeral', tags=['planilha_unificada']) }}
with atendimentos as (
    {{ agrupar_atendimentos() }}
),

perfil_geral as (
    {{ perfil(ref('int_registros'), 'atendimentos', ref('dim_usuarios')) }}
),

unidades_usuario as (
    select distinct
        id_usuario,
        id_unidade
    from {{ ref('int_registros') }}
    where id_unidade is not null
    union distinct
    select distinct
        p.id_usuario,
        a.id_unidade
    from atendimentos as p, unnest(p.atendimentos) as a
    where
        a.id_unidade is not null
        and a.tipo_servico = 'centro_pop'
),

registros_escopo as (
    select
        r.* replace (
            concat(
                cast(r.id_usuario as string),
                ':',
                coalesce(cast(coalesce(r.id_unidade, u.id_unidade) as string), '')
            ) as id_usuario
        )
    from {{ ref('int_registros') }} as r
    left join unidades_usuario as u
        on r.abrangencia = 'pessoa' and r.id_unidade is null and r.id_usuario = u.id_usuario
),

atendimentos_escopo as (
    select
        concat(cast(p.id_usuario as string), ':', coalesce(cast(a.id_unidade as string), '')) as id_usuario,
        array_agg(a) as atendimentos
    from atendimentos as p, unnest(p.atendimentos) as a
    where a.tipo_servico = 'centro_pop'
    group by id_usuario
),

usuarios_escopo as (
    select id_usuario from registros_escopo
    union distinct
    select id_usuario from atendimentos_escopo
),

perfil_scoped as ({{ perfil('registros_escopo', 'atendimentos_escopo', 'usuarios_escopo') }}),

participacoes as (
    select * from registros_escopo
    where tipo_registro = 'participacao'
    qualify row_number() over (
        partition by
            id_usuario order by
            data_presenca desc nulls last,
            hora_presenca desc nulls last, id_atividade desc nulls last, id_registro desc
    ) = 1
),

perfil_por_unidade as (
    select
        split(coalesce(perfil.id_usuario, part.id_usuario), ':')[offset(0)] as id_usuario,
        safe_cast(split(coalesce(perfil.id_usuario, part.id_usuario), ':')[offset(1)] as int64) as id_unidade,
        (select as struct perfil.* except (id_usuario)) as perfil,
        struct(
            {{ perfil_publico_centro_pop('perfil', listas_em_texto=true) }},
            part.nome_atividade as ultima_participacao_atividade,
            part.nome_unidade as ultima_participacao_unidade,
            part.data_presenca as ultima_participacao_data,
            part.hora_presenca as ultima_participacao_hora
        ) as centro_pop
    from perfil_scoped as perfil full join participacoes as part on perfil.id_usuario = part.id_usuario
),

registros_por_usuario as (
    select
        u.id_usuario,
        array_agg((select as struct u.* except (id_usuario)) order by u.id_unidade) as registros
    from perfil_por_unidade as u
    group by u.id_usuario
)

select
    coalesce(cast(g.id_usuario as string), u.id_usuario) as id_usuario,
    if(g.id_usuario is null, null, g) as perfil_geral,
    coalesce(u.registros, []) as registros
from perfil_geral as g
full join registros_por_usuario as u on cast(g.id_usuario as string) = u.id_usuario
