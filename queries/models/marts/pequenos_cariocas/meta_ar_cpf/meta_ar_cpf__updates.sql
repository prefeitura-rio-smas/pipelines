{{ config(materialized='view', tags=['meta_ar_cpf']) }}

with dados as (
    select
        'dados' as tipo,
        'produto' as fonte,
        objectid,
        status,
        status_inativo_motivo,
        cpf_pic,
        cpf_cadun,
        data_entrada,
        data_saida,
        data_ingresso,
        data_particao_cadun,
        cas,
        protocolo_status,
        cast(null as string) as status_monitoramento_cpf
    from {{ ref('int_meta_ar_cpf_delta') }}
    where has_delta
),
status as (
    select
        'status' as tipo,
        'status' as fonte,
        objectid_arcgis as objectid,
        status_programa as status,
        status_inativo_motivo,
        cpf_programa as cpf_pic,
        cpf_programa as cpf_cadun,
        cast(null as date) as data_entrada,
        data_saida,
        cast(null as date) as data_ingresso,
        cast(null as date) as data_particao_cadun,
        cast(null as string) as cas,
        protocolo_status_programa as protocolo_status,
        'inativo' as status_monitoramento_cpf
    from {{ ref('int_meta_ar_cpf_status_sync') }}
)
select * from dados
union all
select * from status
