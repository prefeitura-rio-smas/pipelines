{{ config(materialized='view', tags=['meta_ar_cpf', 'pequenos_cariocas']) }}

-- View compartilhada: meta_ar_cpf (sync ArcGIS, 06:00) e relatório diário (10:00).
-- O build diário a inclui como ancestral dos marts; não é materializada.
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
