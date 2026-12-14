{{ config(materialized='view', tags=['pequenos_cariocas', 'daily']) }}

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
