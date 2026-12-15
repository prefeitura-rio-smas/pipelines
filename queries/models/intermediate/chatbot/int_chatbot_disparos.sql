{{ config(materialized='table', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Intermediate: tratamento principal dos disparos de WhatsApp do chatbot
-- (CRM/Salesforce). Genérico: o recorte de campanha fica nos consumidores.
-- Grão: 1 linha por disparo (id_disparo).
with source as (
    select * from {{ ref('raw_iplan_chatbot_disparos') }}
),

final as (
    select  -- noqa: ST06
        id_disparo,
        nome_hsm,
        nome_campanha,
        regexp_replace(cpf, r'\D', '') as cpf,
        data_particao,
        mensagem_datahora,
        status_entrega,
        indicador_falha,
        falha_tipo,
        foi_entregue,
        foi_lida,
        foi_respondida
    from source
    where
        plataforma_origem = 'SALESFORCE'
        and indicador
        and cpf is not null
        and data_particao >= date_sub(current_date(), interval 180 day)
        and not regexp_contains(
            lower(concat(coalesce(nome_hsm, ''), ' ', coalesce(nome_campanha, ''))),
            r'(^|[^a-z])teste?($|[^a-z])'
        )
)

select * from final
