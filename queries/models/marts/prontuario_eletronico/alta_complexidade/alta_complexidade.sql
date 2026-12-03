{{ config(alias='dim_alta_complexidade', schema='core' if target.name == 'prod' else 'gerenciamento__dbt', tags=['pu_dimensoes']) }}
with historico as (
    select
        a.id_usuario,
        array_agg(struct(
            a.id_ciclo, a.id_unidade, u.nome_unidade,
            a.data_entrada, a.data_saida,
            {{ map_coluna_motivo_desligamento('a.motivo_saida') }} as motivo_saida,
            case
                when
                    a.data_entrada is not null
                    and coalesce(a.data_saida, current_date('America/Sao_Paulo')) >= a.data_entrada
                    then date_diff(coalesce(a.data_saida, current_date('America/Sao_Paulo')), a.data_entrada, day)
            end as tempo_permanencia_dias
        ) order by a.data_entrada, a.id_ciclo) as historico
    from {{ ref('raw_usuarios_acolhimentos') }} as a
    inner join {{ ref('dim_usuarios') }} as u_pac on a.id_usuario = u_pac.id_usuario
    left join {{ ref('dim_unidades') }} as u on a.id_unidade = u.id_unidade
    where a.data_entrada <= current_date('America/Sao_Paulo')
    group by a.id_usuario
),

registros as (
    select
        p.id_usuario,
        array_agg((
            select as struct
                h.*,
                coalesce(e.email_filtro, '') as email_filtro
        ) order by h.data_entrada, h.id_ciclo) as registros
    from historico as p, unnest(p.historico) as h
    left join {{ ref('int_filtro_email_unidades') }} as e on h.id_unidade = e.id_unidade
    group by p.id_usuario
),

medico as (
    select
        id_usuario,
        case upper(trim(cast(flag_uso_substancias_psicoativas as string)))
            when 'S' then 'Sim'
            when 'N' then 'Não'
        end as flag_uso_substancias_psicoativas
    from {{ ref('raw_usuarios_informacoes_medicas') }}
    qualify row_number() over (
        partition by id_usuario
        order by
            data_cadastro desc nulls last,
            data_informacao_comorbidades desc nulls last,
            id_unidade_cadastro desc nulls last,
            flag_uso_substancias_psicoativas desc nulls last,
            flag_possui_comorbidade desc nulls last
    ) = 1
),

drogas as (
    select
        id_usuario,
        array_agg(
            struct(
                descricao_droga as descricao,
                categoria_droga as categoria
            )
            order by descricao_droga, categoria_droga
        ) as drogas
    from (
        select distinct
            id_usuario,
            descricao_droga,
            categoria_droga
        from {{ ref('raw_usuarios_drogas') }}
    )
    group by id_usuario
)

select
    p.id_usuario,
    u_pac.id_familia,
    medico.flag_uso_substancias_psicoativas,
    p.historico,
    coalesce(drogas.drogas, []) as drogas,
    coalesce(r.registros, []) as registros,
    array(
        select as struct ciclo.*
        from unnest(p.historico) as ciclo
        order by
            if(ciclo.data_saida is null, 0, 1), ciclo.data_entrada desc nulls last,
            ciclo.id_ciclo desc, to_json_string(ciclo) desc
        limit 1
    )[safe_offset(0)] as ultimo_ciclo
from historico as p
inner join {{ ref('dim_usuarios') }} as u_pac on p.id_usuario = u_pac.id_usuario
left join medico on p.id_usuario = medico.id_usuario
left join drogas on p.id_usuario = drogas.id_usuario
left join registros as r on p.id_usuario = r.id_usuario
