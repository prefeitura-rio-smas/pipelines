{{ config(materialized='view', tags=['meta_ar_cpf']) }}

select
    objectid,
    case
        when status_monitoramento_cpf = 'inativo' then 'status'
        else 'dados'
    end as tipo,
    status,
    status_inativo_motivo,
    status_monitoramento_cpf,
    cpf_pic,
    cpf_cadun,
    data_entrada,
    data_saida,
    data_ingresso,
    data_particao_cadun,
    cas,
    protocolo_status
from {{ ref('int_meta_ar_cpf__delta') }}
where has_delta
