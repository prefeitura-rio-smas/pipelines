{{
    config(
        alias='int_centro_pop_atendimentos_particao',
        schema='core' if target.name == 'prod' else 'gerenciamento__dbt',
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='id_atendimento_modulo',
        full_refresh=false,
        partition_by={
            'field': 'data_particao',
            'data_type': 'date',
            'granularity': 'day',
        },
        cluster_by=['id_unidade', 'id_atendimento_modulo'],
        tags=['centro_pop_mensal', 'planilha_unificada'],
    )
}}
-- Ledger incremental append-only da primeira chegada de cada atendimento Centro POP no BigQuery.
-- Carga inicial: backfill por data_cadastro_atendimento (fallback data_atendimento / extração).
-- Cargas diárias: data de extração Airbyte (America/Sao_Paulo), preservando registros já vistos.

with unidades_centro_pop as (
    select id_unidade
    from {{ ref('dim_unidades') }}
    where tipo_unidade = 'Centro POP'
),

atendimentos_raw as (
    select
        id_atendimento_modulo,
        id_unidade,
        data_atendimento,
        data_cadastro_atendimento,
        data_extracao_origem
    from {{ ref('raw_atendimentos_familias') }}
    union all
    select
        id_atendimento_modulo,
        id_unidade,
        data_atendimento,
        data_cadastro_atendimento,
        data_extracao_origem
    from {{ ref('raw_atendimentos_usuarios') }}
),

atendimentos_centro_pop as (
    select
        a.id_atendimento_modulo,
        a.id_unidade,
        a.data_atendimento,
        a.data_cadastro_atendimento,
        a.data_extracao_origem
    from atendimentos_raw as a
    inner join unidades_centro_pop as u on a.id_unidade = u.id_unidade
)

select
    a.id_atendimento_modulo,
    a.id_unidade,
    {% if is_incremental() %}
        coalesce(
            date(a.data_extracao_origem, 'America/Sao_Paulo'),
            current_date('America/Sao_Paulo')
        ) as data_particao,
        coalesce(a.data_extracao_origem, current_timestamp()) as timestamp_primeira_carga,
        'ingestao_diaria' as origem_data_particao
    {% else %}
        coalesce(
            safe_cast(a.data_cadastro_atendimento as date),
            safe_cast(a.data_atendimento as date),
            date(a.data_extracao_origem, 'America/Sao_Paulo'),
            current_date('America/Sao_Paulo')
        ) as data_particao,
        coalesce(a.data_extracao_origem, current_timestamp()) as timestamp_primeira_carga,
        'backfill_cadastro' as origem_data_particao
    {% endif %}
from atendimentos_centro_pop as a
{% if is_incremental() %}
    where not exists (
        select 1
        from {{ this }} as existente
        where existente.id_atendimento_modulo = a.id_atendimento_modulo
    )
{% endif %}
