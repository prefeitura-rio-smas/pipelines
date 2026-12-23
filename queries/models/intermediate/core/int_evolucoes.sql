with adm as (
    select
        *,
        'administrativa' as origem_modulo
    from {{ ref('raw_evolucoes_administrativas') }}
    -- A fonte administrativa pode repetir o mesmo id_evolucao (ex.: duplicação no sync Airbyte).
    qualify row_number() over (
        partition by id_evolucao
        order by
            data_cancelamento desc nulls last,
            data_evolucao desc nulls last,
            length(coalesce(descricao_evolucao, '')) desc,
            id_paciente asc nulls last,
            id_unidade asc nulls last,
            id_login asc nulls last
    ) = 1
),

fam as (
    select
        *,
        'familia' as origem_modulo
    from {{ ref('raw_evolucoes_familias') }}
    -- A fonte familiar pode repetir o mesmo id_evolucao no sync Airbyte.
    qualify row_number() over (
        partition by id_evolucao
        order by
            data_cancelamento desc nulls last,
            data_evolucao desc nulls last,
            length(coalesce(descricao_evolucao, '')) desc,
            id_familia asc nulls last,
            id_paciente asc nulls last,
            id_unidade asc nulls last,
            id_profissional asc nulls last
    ) = 1
),

usu as (
    select
        *,
        'usuario' as origem_modulo
    from {{ ref('raw_evolucoes_usuarios') }}
    -- Garante unicidade no grão (id_evolucao, id_usuario) contra duplicações no sync Airbyte.
    qualify row_number() over (
        partition by id_evolucao, id_usuario
        order by
            data_cancelamento desc nulls last,
            data_evolucao desc nulls last,
            length(coalesce(descricao_evolucao, '')) desc,
            id_unidade asc nulls last,
            id_profissional asc nulls last
    ) = 1
),

grupo as (
    select
        a.id_unidade,
        e.id_profissional,
        e.data_evolucao,
        e.descricao_evolucao,
        e.tipo_evolucao,
        'grupo' as origem_modulo,
        null as id_familia,
        null as modulo_prontuario,
        e.codigo_abrangencia,
        null as id_paciente_familia,
        e.id_evolucao_grupo,
        e.id_evolucao,
        e.id_atividade,
        cast(null as datetime) as data_cancelamento,
        safe_cast(trim(pac) as int64) as id_usuario
    from {{ ref('raw_evolucoes_grupo') }} as e
    left join {{ ref('raw_atividades_grupo') }} as a
        on e.id_atividade = a.id_atividade
    cross join
        unnest(
            split(replace(replace(e.lista_pacientes, '(', ''), ')', ''), ',')
        ) as pac
    where
        e.lista_pacientes != '()'
        and e.lista_pacientes is not null
        and e.lista_pacientes != ''
        and trim(pac) != ''
        and safe_cast(trim(pac) as int64) is not null
        and e.data_cancelamento is null
    qualify row_number() over (
        partition by e.id_evolucao, safe_cast(trim(pac) as int64)
        order by
            e.data_evolucao desc nulls last,
            length(coalesce(e.descricao_evolucao, '')) desc,
            a.id_unidade asc nulls last,
            e.id_profissional asc nulls last
    ) = 1
),

uniao as (
    select
        id_paciente as id_usuario,
        id_unidade,
        id_login as id_profissional,
        data_evolucao,
        descricao_evolucao,
        tipo_evolucao,
        origem_modulo,
        null as id_familia,
        null as modulo_prontuario,
        null as codigo_abrangencia,
        null as id_paciente_familia,
        null as id_evolucao_grupo,
        id_evolucao,
        null as id_atividade,
        cast(data_cancelamento as datetime) as data_cancelamento
    from adm
    union all
    select
        null as id_usuario,
        id_unidade,
        id_profissional,
        data_evolucao,
        descricao_evolucao,
        tipo_evolucao,
        origem_modulo,
        id_familia,
        modulo_prontuario,
        modulo_prontuario as codigo_abrangencia,
        id_paciente as id_paciente_familia,
        null as id_evolucao_grupo,
        id_evolucao,
        null as id_atividade,
        cast(data_cancelamento as datetime) as data_cancelamento
    from fam
    union all
    select
        id_usuario,
        id_unidade,
        id_profissional,
        data_evolucao,
        descricao_evolucao,
        tipo_evolucao,
        origem_modulo,
        null as id_familia,
        null as modulo_prontuario,
        codigo_abrangencia,
        null as id_paciente_familia,
        null as id_evolucao_grupo,
        id_evolucao,
        null as id_atividade,
        cast(data_cancelamento as datetime) as data_cancelamento
    from usu
    union all
    select
        id_usuario,
        id_unidade,
        id_profissional,
        data_evolucao,
        descricao_evolucao,
        tipo_evolucao,
        origem_modulo,
        null as id_familia,
        null as modulo_prontuario,
        codigo_abrangencia,
        null as id_paciente_familia,
        id_evolucao_grupo,
        id_evolucao,
        id_atividade,
        cast(data_cancelamento as datetime) as data_cancelamento
    from grupo
)

select * from uniao
