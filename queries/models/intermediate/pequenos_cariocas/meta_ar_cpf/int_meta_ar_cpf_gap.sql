{{ config(materialized='ephemeral', tags=['meta_ar_cpf']) }}

select
    *,
    'em_gap' as status_gap
from {{ ref('int_meta_ar_cpf_participante') }}
where situacao = 'Irregular'
  and protocolo_status = 'irregular'
  and cpf_pic is null
