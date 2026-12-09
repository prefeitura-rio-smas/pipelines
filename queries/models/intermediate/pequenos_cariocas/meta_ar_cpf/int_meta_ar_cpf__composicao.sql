{{ config(materialized='view', tags=['meta_ar_cpf']) }}

with iplan as (

    select * from {{ ref('int_meta_ar_cpf__iplan') }}

),

membros as (

    select * from {{ ref('int_meta_ar_cpf__membros') }}

),

cadunico as (

    select * from {{ ref('int_meta_ar_cpf__cadunico') }}

)

select  -- noqa: ST06
    iplan.id_membro_familia,
    iplan.id_familia,
    regexp_replace(iplan.cpf_pic, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_pic,
    cadunico.cpf_cadun,
    iplan.nome,
    iplan.sexo,
    iplan.nascimento_data,
    iplan.idade,
    iplan.subprefeitura,
    iplan.regiao_administrativa,
    cast(null as string) as bairro,
    iplan.grupo,
    iplan.grupo_detalhado,
    iplan.status,
    iplan.situacao,
    iplan.status_inativo_motivo,
    cadunico.cas,
    iplan.protocolo_secretaria,
    iplan.protocolo_id,
    iplan.protocolo_descricao,
    iplan.protocolo_status,
    iplan.protocolo_data_referencia,
    cadunico.condicao_cadastro_cadun,
    cadunico.data_atualizacao_cadun,
    cadunico.nome_rf_cadun,
    cadunico.cpf_rf_cadun,
    cadunico.telefone_cadun,
    cadunico.bairro_cadun,
    cadunico.unidade_territorial_cadun,
    cadunico.endereco_cadun,
    cadunico.complemento_cadun,
    cadunico.complemento_adicional_cadun,
    cadunico.refencia_logradouro_cadun,
    cadunico.data_particao_cadun,
    iplan.data_ingresso,
    cadunico.data_particao,
    cadunico.data_base_cadunico,
    iplan.data_referencia_participante,
    coalesce(
        iplan.status = 'Ativo'
        and iplan.situacao = 'Irregular'
        and iplan.protocolo_status = 'irregular'
        and iplan.cpf_pic is null,
        false
    ) as is_sem_cpf
from iplan
inner join membros on iplan.id_membro_familia = membros.id_membro_familia
left join cadunico on iplan.id_membro_familia = cadunico.id_membro_familia
