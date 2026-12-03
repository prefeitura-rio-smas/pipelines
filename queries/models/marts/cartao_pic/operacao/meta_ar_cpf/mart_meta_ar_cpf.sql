{{ config(
    materialized='incremental',
    unique_key='id_membro_familia',
    partition_by={'field': 'data_particao', 'data_type': 'date'},
    incremental_strategy='insert_overwrite',
    tags=['meta_ar_cpf']
) }}

with today as (
    select * from {{ ref('int_meta_ar_cpf_gap') }}
    where data_particao = date '{{ var("data_particao", "2026-11-13") }}'
),
min_entrada as (
    select id_membro_familia, min(data_particao) as data_entrada
    from {{ this }}
    group by id_membro_familia
),
final as (
    select
        today.* except(status_gap, data_base_cadunico, data_referencia_participante, situacao, data_ingresso),
        coalesce(me.data_entrada, today.data_particao) as data_entrada,
        cast(null as date) as data_saida,
        today.data_ingresso
    from today
    left join min_entrada me using (id_membro_familia)
)
select * from final
