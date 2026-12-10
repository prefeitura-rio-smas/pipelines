{{ config(materialized='view', tags=['meta_ar_cpf']) }}

select
    id_membro_familia,
    protocolo_id,
    protocolo_secretaria,
    protocolo_descricao,
    protocolo_status,
    protocolo_data_referencia_particicao as protocolo_data_referencia
from {{ source('iplan', 'protocolo_estado_atual') }}
