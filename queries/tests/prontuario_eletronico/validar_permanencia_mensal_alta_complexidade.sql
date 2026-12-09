{{ config(tags=['planilha_unificada']) }}

with permanencia_esperada as (
    select
        d.seqciclo as id_ciclo,
        cast(d.seqpac as string) as id_usuario,
        coalesce(cast(c.id_unidade as string), '') as id_unidade,
        date_trunc(d.data_referencia, month) as mes_referencia,
        count(distinct d.data_referencia) as dias
    from {{ ref('mart_acolhimento_diaria') }} as d
    left join {{ ref('raw_usuarios_acolhimentos') }} as c
        on d.seqpac = c.id_usuario and d.seqciclo = c.id_ciclo
    group by d.seqpac, c.id_unidade, d.seqciclo, mes_referencia
),

ciclos_esperados as (
    select
        id_usuario,
        id_unidade,
        id_ciclo,
        max(mes_referencia) as mes_referencia,
        sum(dias) as dias
    from permanencia_esperada
    group by id_usuario, id_unidade, id_ciclo
),

permanencia_publicada as (
    select
        p.id_usuario,
        p.id_unidade,
        m.id_ciclo,
        m.mes_referencia,
        count(*) as registros,
        max(m.tempo_permanencia_dias) as dias
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade.historico_mensal) as m
    group by p.id_usuario, p.id_unidade, m.id_ciclo, m.mes_referencia
),

ciclos_publicados as (
    select
        p.id_usuario,
        p.id_unidade,
        r.id_ciclo,
        count(*) as registros,
        max(r.mes_referencia) as mes_referencia,
        max(r.tempo_permanencia_dias) as dias
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade.registros) as r
    group by p.id_usuario, p.id_unidade, r.id_ciclo
),

resumo as (
    select
        p.id_usuario,
        p.id_unidade,
        p.alta_complexidade.id_ciclo,
        p.alta_complexidade.mes_referencia,
        p.alta_complexidade.tempo_permanencia_dias as dias,
        array_length(p.alta_complexidade.registros) as qtd_registros,
        (
            select as struct
                max(m.mes_referencia) as mes_referencia,
                sum(m.tempo_permanencia_dias) as tempo_permanencia_dias
            from unnest(p.alta_complexidade.historico_mensal) as m
            where m.id_ciclo = p.alta_complexidade.id_ciclo
        ) as consolidado_ciclo
    from {{ ref('prontuario_eletronico') }} as p
)

select
    'historico_mensal' as campo,
    coalesce(e.id_usuario, p.id_usuario) as id_usuario,
    coalesce(e.id_unidade, p.id_unidade) as id_unidade,
    coalesce(e.id_ciclo, p.id_ciclo) as id_ciclo,
    coalesce(e.mes_referencia, p.mes_referencia) as mes_referencia,
    e.dias as dias_esperados,
    p.dias as dias_publicados,
    p.registros
from permanencia_esperada as e
full join permanencia_publicada as p
    on
        e.id_usuario = p.id_usuario
        and e.id_unidade = p.id_unidade
        and e.id_ciclo = p.id_ciclo
        and e.mes_referencia = p.mes_referencia
where e.dias is null or p.registros is distinct from 1 or p.dias is distinct from e.dias

union all

select
    'registros' as campo,
    coalesce(e.id_usuario, p.id_usuario) as id_usuario,
    coalesce(e.id_unidade, p.id_unidade) as id_unidade,
    coalesce(e.id_ciclo, p.id_ciclo) as id_ciclo,
    coalesce(e.mes_referencia, p.mes_referencia) as mes_referencia,
    e.dias as dias_esperados,
    p.dias as dias_publicados,
    p.registros
from ciclos_esperados as e
full join ciclos_publicados as p
    on
        e.id_usuario = p.id_usuario
        and e.id_unidade = p.id_unidade
        and e.id_ciclo = p.id_ciclo
where
    e.dias is null
    or p.registros is distinct from 1
    or p.dias is distinct from e.dias
    or p.mes_referencia is distinct from e.mes_referencia

union all

select
    'resumo' as campo,
    id_usuario,
    id_unidade,
    id_ciclo,
    mes_referencia,
    consolidado_ciclo.tempo_permanencia_dias as dias_esperados,
    dias as dias_publicados,
    qtd_registros as registros
from resumo
where
    (id_ciclo is null and qtd_registros > 0)
    or (id_ciclo is not null and qtd_registros = 0)
    or mes_referencia is distinct from consolidado_ciclo.mes_referencia
    or dias is distinct from consolidado_ciclo.tempo_permanencia_dias
