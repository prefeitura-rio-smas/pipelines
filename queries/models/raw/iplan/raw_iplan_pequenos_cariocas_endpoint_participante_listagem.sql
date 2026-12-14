{{ config(materialized='view', tags=['meta_ar_cpf', 'pequenos_cariocas']) }}

-- View compartilhada: meta_ar_cpf (sync ArcGIS, 06:00) e relatório diário (10:00).
-- O build diário a inclui como ancestral dos marts; não é materializada.
-- Camada Raw: endpoint de participantes do app Pequenos Cariocas.
-- 1 linha por membro (id_membro_familia). Snapshot da listagem do app.
select
    id_familia,
    id_membro_familia,
    nome,
    sexo,
    nascimento_data,
    idade,
    status,
    situacao,
    cpf,
    grupo,
    subprefeitura,
    regiao_administrativa,
    bairro,
    status_inativo_motivo,
    current_date() as data_referencia_participante
from {{ source('iplan_app', 'endpoint_participante_listagem') }}
