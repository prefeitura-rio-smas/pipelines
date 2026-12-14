{{ config(materialized='view', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Raw: disparos de WhatsApp do CRM (fct_chatbot).
-- 1 linha por disparo. Nome da campanha vem em hsm.nome_hsm.
select
    hsm.id_disparo,
    hsm.nome_hsm,
    hsm.nome_campanha,
    hsm.indicador,
    contato.cpf,
    plataforma_origem,
    data_particao,
    mensagem_datahora,
    status_entrega,
    indicador_falha,
    falha_tipo,
    foi_entregue,
    foi_lida,
    foi_respondida
from {{ source('rmi_conversas', 'chatbot') }}
