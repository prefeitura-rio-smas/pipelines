{{ config(
    materialized='view',
    tags=['meta_ar_cpf'],
    alias="delta_feedback_meta_acordo_resultados_cpf" if target.name == 'prod' else "delta_feedback_meta_ar_cpf",
) }}

with d as (
    select * from {{ ref('int_meta_ar_cpf_delta') }}
    where has_delta
)
select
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
    protocolo_status
from d
