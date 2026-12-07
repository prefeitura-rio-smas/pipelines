{{ config(materialized='view', tags=['meta_ar_cpf']) }}

with m as (

    select * from {{ ref('int_meta_ar_cpf__estado') }}
    where data_particao = (
        select max(data_particao)
        from {{ ref('int_meta_ar_cpf__estado') }}
    )

),

cw as (

    select * from {{ source('pequenos_cariocas', 'crosswalk_meta_acordo_resultados_cpf') }}

),

r as (

    select * from {{ ref('raw_meta_ar_cpf') }}

)

select
    cw.objectid_arcgis as objectid,
    m.id_membro_familia,
    m.status,
    m.status_inativo_motivo,
    m.status_monitoramento_cpf,
    m.cpf_pic,
    m.cpf_cadun,
    m.data_entrada,
    m.data_saida,
    m.data_ingresso,
    m.data_particao_cadun,
    m.cas,
    m.protocolo_status,
    r.status as status_layer,
    r.status_inativo_motivo as status_inativo_motivo_layer,
    r.status_monitoramento_cpf as status_monitoramento_cpf_layer,
    r.cpf_pic as cpf_pic_layer,
    r.cpf_cadun as cpf_cadun_layer,
    r.data_entrada as data_entrada_layer,
    r.data_saida as data_saida_layer,
    r.data_ingresso as data_ingresso_layer,
    r.data_particao_cadun as data_particao_cadun_layer,
    r.cas as cas_layer,
    r.protocolo_status as protocolo_status_layer,
    (
        m.status is distinct from r.status
        or m.status_inativo_motivo is distinct from r.status_inativo_motivo
        or m.status_monitoramento_cpf is distinct from r.status_monitoramento_cpf
        or m.cpf_pic is distinct from r.cpf_pic
        or m.cpf_cadun is distinct from r.cpf_cadun
        or m.data_entrada is distinct from r.data_entrada
        or m.data_saida is distinct from r.data_saida
        or m.data_ingresso is distinct from r.data_ingresso
        or m.data_particao_cadun is distinct from r.data_particao_cadun
        or m.cas is distinct from r.cas
        or m.protocolo_status is distinct from r.protocolo_status
    ) as has_delta
from m
join cw on m.id_membro_familia = cw.id_membro_familia
left join r on cw.objectid_arcgis = cast(r.objectid as int64)
