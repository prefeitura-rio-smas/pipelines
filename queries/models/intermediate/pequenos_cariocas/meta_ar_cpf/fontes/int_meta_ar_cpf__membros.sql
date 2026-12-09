{{ config(materialized='table', tags=['meta_ar_cpf']) }}

{% set particao_membros = obter_particao_membros() %}

select distinct
    id_familia,
    id_membro_familia
from {{ source('cadunico', 'identificacao_primeira_pessoa') }}
where
    data_particao = date('{{ particao_membros }}')
    and estado_cadastral = 'Cadastrado'
