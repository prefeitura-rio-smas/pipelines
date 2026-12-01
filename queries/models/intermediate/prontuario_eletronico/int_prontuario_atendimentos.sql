{{ config(materialized='table', tags=['daily', 'planilha_unificada']) }}

-- Preserva o contrato da relação existente para consumidores externos.
select
    modulo,
    cas,
    tipo_unidade,
    unidade_atendimento,
    email_unidade,
    email_cas,
    seq_atendimento,
    data_de_atendimento,
    hora_de_atendimento,
    id_usuario,
    id_familia,
    nome_atendimento_original,
    profissional_id,
    profissional,
    profissional_cbo_original,
    profissional_cbo,
    cadastrante,
    data_cadastro_atendimento,
    tipo_atendimento,
    nome_atendimento,
    id_atendimento,
    email,
    projetos_sociais,
    _id_tipo_atendimento,
    _flag_cancelado,
    _id_unidade
from {{ ref('int_acolherio_atendimentos') }}
