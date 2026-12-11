{{ config(alias='dim_alta_complexidade', schema='core' if target.name == 'prod' else 'gerenciamento__dbt', tags=['pu_dimensoes']) }}
with usuarios_validos as (
    select
        id_usuario,
        id_familia,
        flag_uso_substancias_psicoativas,
        drogas
    from {{ ref('dim_usuarios') }}
    where nome is not null
),

diaria_valida as (
    select
        d.id_usuario,
        d.id_ciclo,
        d.id_unidade,
        d.data_entrada,
        d.data_saida,
        d.motivo_saida,
        d.data_referencia,
        date_trunc(d.data_referencia, month) as mes_referencia
    from {{ ref('fct_acolhimento_diaria') }} as d
    inner join usuarios_validos as u_pac
        on d.id_usuario = u_pac.id_usuario
),

diaria_por_mes as (
    select
        id_usuario,
        id_ciclo,
        id_unidade,
        mes_referencia,
        any_value(data_entrada) as data_entrada,
        any_value(data_saida) as data_saida,
        any_value(motivo_saida) as motivo_saida,
        count(distinct data_referencia) as tempo_permanencia_dias
    from diaria_valida
    group by id_usuario, id_ciclo, id_unidade, mes_referencia
),

diaria_por_unidade_mes as (
    select
        id_usuario,
        id_unidade,
        mes_referencia,
        count(distinct data_referencia) as tempo_permanencia_dias
    from diaria_valida
    group by id_usuario, id_unidade, mes_referencia
),

ciclos as (
    select
        m.id_usuario,
        m.id_ciclo,
        m.id_unidade,
        u.nome_unidade,
        any_value(m.data_entrada) as data_entrada,
        any_value(m.data_saida) as data_saida,
        if(any_value(m.data_saida) is null, 'Acolhido', 'Desligado') as status_acolhimento,
        case
            when any_value(m.data_saida) is null then null
            else coalesce(
                nullif(trim({{ map_coluna_motivo_desligamento('any_value(m.motivo_saida)') }}), ''),
                'Não informado'
            )
        end as motivo_saida,
        sum(m.tempo_permanencia_dias) as tempo_permanencia_dias,
        max(m.mes_referencia) as mes_referencia
    from diaria_por_mes as m
    left join {{ ref('dim_unidades') }} as u
        on m.id_unidade = u.id_unidade
    group by m.id_usuario, m.id_ciclo, m.id_unidade, u.nome_unidade
),

historico as (
    select
        c.id_usuario,
        any_value(u_pac.id_familia) as id_familia,
        any_value(u_pac.flag_uso_substancias_psicoativas) as flag_uso_substancias_psicoativas,
        any_value(u_pac.drogas) as drogas,
        array_agg(struct(
            c.id_ciclo,
            c.id_unidade,
            c.nome_unidade,
            c.data_entrada,
            c.data_saida,
            c.status_acolhimento,
            c.motivo_saida,
            c.tempo_permanencia_dias,
            c.mes_referencia
        ) order by c.data_entrada, c.id_ciclo) as historico
    from ciclos as c
    inner join usuarios_validos as u_pac
        on c.id_usuario = u_pac.id_usuario
    group by c.id_usuario
),

historico_mensal as (
    select
        id_usuario,
        array_agg(struct(
            id_ciclo,
            id_unidade,
            mes_referencia,
            tempo_permanencia_dias
        ) order by data_entrada asc, id_ciclo asc, mes_referencia desc) as historico_mensal
    from diaria_por_mes
    group by id_usuario
),

historico_mensal_unidade as (
    select
        id_usuario,
        array_agg(struct(
            id_unidade,
            mes_referencia,
            tempo_permanencia_dias
        ) order by id_unidade asc, mes_referencia desc) as historico_mensal_unidade
    from diaria_por_unidade_mes
    group by id_usuario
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
)

select
    p.id_usuario,
    p.id_familia,
    p.flag_uso_substancias_psicoativas,
    p.historico,
    p.drogas,
    coalesce(r.registros, []) as registros,
    coalesce(hm.historico_mensal, []) as historico_mensal,
    coalesce(hmu.historico_mensal_unidade, []) as historico_mensal_unidade,
    array(
        select as struct ciclo.*
        from unnest(p.historico) as ciclo
        order by
            if(ciclo.data_saida is null, 0, 1), ciclo.data_entrada desc nulls last,
            ciclo.id_ciclo desc, to_json_string(ciclo) desc
        limit 1
    )[safe_offset(0)] as ultimo_ciclo
from historico as p
left join registros as r on p.id_usuario = r.id_usuario
left join historico_mensal as hm on p.id_usuario = hm.id_usuario
left join historico_mensal_unidade as hmu on p.id_usuario = hmu.id_usuario
