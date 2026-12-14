{{ config(materialized='view', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Raw: estado atual dos protocolos do Pequenos Cariocas.
select
    id_membro_familia,
    protocolo_id,
    protocolo_secretaria,
    protocolo_descricao,
    protocolo_status,
    pic_grupo,
    protocolo_data_referencia_particicao as protocolo_data_referencia
from {{ source('iplan', 'protocolo_estado_atual') }}
