{{
    config(
        materialized='view',
        schema='core' if target.name == 'prod' else 'gerenciamento__dbt',
        tags=['daily', 'planilha_unificada'],
    )
}}
-- View base para o dbt snapshot diário do escopo Centro POP (`snapshot_centro_pop`).
-- Custo zero de armazenamento; concentra o recorte Centro POP da prontuario_eletronico
-- e os metadados de calendário do 5º dia útil para o snapshot SCD2 em relatorio.
-- noqa: disable=ST06

with data_base as (
    select current_date('America/Sao_Paulo') as data_snapshot
),

dias_uteis_ate_hoje as (
    select count(*) as qtd_dias_uteis
    from data_base as b
    cross join
        unnest(
            generate_date_array(
                date_trunc(b.data_snapshot, month),
                b.data_snapshot
            )
        ) as dia
    where extract(dayofweek from dia) between 2 and 6
),

referencia_calendario as (
    select
        b.data_snapshot,
        timestamp(b.data_snapshot, 'America/Sao_Paulo') as data_snapshot_ts,
        date_trunc(b.data_snapshot, month) as mes_snapshot,
        date_sub(date_trunc(b.data_snapshot, month), interval 1 month) as mes_competencia_fechamento,
        if(
            extract(dayofweek from b.data_snapshot) between 2 and 6,
            d.qtd_dias_uteis,
            0
        ) as dia_util_mes,
        {{ extrair_ultima_atualizacao('raw_configuracoes_sistema') }} as ultima_atualizacao
    from data_base as b
    cross join dias_uteis_ate_hoje as d
),

escopo_centro_pop as (
    select
        p.id_usuario_unidade,
        p.id_usuario,
        p.id_unidade,
        p.nome_unidade,
        p.email_filtro,
        p.usuario,
        p.familias,
        p.projetos_sociais,
        p.atendimentos,
        p.evolucoes,
        p.centro_pop
    from {{ ref('prontuario_eletronico') }} as p
    where
        array_length(p.centro_pop.registros) > 0
        or array_length(p.centro_pop.historico_mensal) > 0
        or p.centro_pop.unidades_atendimento != ''
        or p.atendimentos.quantidade_centro_pop > 0
)

select
    cal.data_snapshot,
    cal.data_snapshot_ts,
    cal.mes_snapshot,
    cal.mes_competencia_fechamento,
    cal.dia_util_mes,
    (cal.dia_util_mes = 5) as flag_quinto_dia_util,
    cal.ultima_atualizacao,
    cp.id_usuario_unidade,
    cp.id_usuario,
    cp.id_unidade,
    cp.nome_unidade,
    cp.email_filtro,
    cp.usuario,
    cp.familias,
    cp.projetos_sociais,
    cp.atendimentos,
    cp.evolucoes,
    cp.centro_pop
from escopo_centro_pop as cp
cross join referencia_calendario as cal
