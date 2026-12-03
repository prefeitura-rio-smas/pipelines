{{ config(materialized='view', tags=['meta_ar_cpf']) }}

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
    grupo_detalhado,
    subprefeitura,
    regiao_administrativa,
    bairro,
    status_inativo_motivo,
    current_date() as data_referencia_participante
from {{ source('iplan_app', 'endpoint_participante_listagem') }}
