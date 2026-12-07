{{ config(
    materialized='incremental',
    unique_key='id_membro_familia',
    partition_by={'field': 'data_particao', 'data_type': 'date'},
    incremental_strategy='insert_overwrite',
    tags=['meta_ar_cpf']
) }}

with today as (
    select * from {{ ref('int_meta_ar_cpf_gap') }}
    where data_particao = (select max(data_particao) from {{ ref('int_meta_ar_cpf_gap') }})
),
{% if is_incremental() %}
min_entrada as (
    select id_membro_familia, min(data_particao) as data_entrada
    from {{ this }}
    group by id_membro_familia
),
{% endif %}
final as (
    select
        today.* except(status_gap, data_base_cadunico, data_referencia_participante, situacao, data_ingresso),
        {% if is_incremental() %}
        coalesce(me.data_entrada, today.data_particao) as data_entrada,
        {% else %}
        today.data_particao as data_entrada,
        {% endif %}
        cast(null as date) as data_saida,
        today.data_ingresso
    from today
    {% if is_incremental() %}
    left join min_entrada me using (id_membro_familia)
    {% endif %}
)
select * from final
