{{ config(materialized='ephemeral', tags=['meta_ar_cpf']) }}

with app as (

    select * from {{ ref('raw_iplan_pequenos_cariocas_endpoint_participante_listagem') }}

),

part as (

    select * from {{ ref('raw_iplan__participantes') }}

),

protocolo as (

    select *
    from {{ ref('raw_iplan_pequenos_cariocas_protocolo_estado_atual') }}
    where protocolo_id = 'smas_acesso_cpf_certidao_nascimento'

)

select
    app.id_membro_familia,
    app.id_familia,
    app.nome,
    app.sexo,
    app.nascimento_data,
    app.idade,
    app.status,
    app.situacao,
    app.status_inativo_motivo,
    app.cpf as cpf_pic,
    app.grupo,
    app.subprefeitura,
    app.regiao_administrativa,
    app.bairro,
    app.data_referencia_participante,
    part.pic.grupo as grupo_detalhado,
    part.pic.data_ingresso,
    protocolo.protocolo_secretaria,
    protocolo.protocolo_id,
    protocolo.protocolo_descricao,
    protocolo.protocolo_status,
    protocolo.protocolo_data_referencia
from app
left join part on app.id_membro_familia = part.id_membro_familia
left join protocolo on app.id_membro_familia = protocolo.id_membro_familia
