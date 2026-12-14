{{ config(materialized='table', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Mart: relatório Pequenos Cariocas (prontuário).
-- Grão: 1 linha por evolução do instrumento Pequenos Cariocas (código 20)
-- registrada em uma das 10 CRAS. Contrato de colunas idêntico ao da tabela
-- viva `acolherio.mart_pequenos_cariocas` (fidelidade da fase de migração).
with base as (
    select * from {{ ref('int_pequenos_cariocas_evolucoes') }}
),

participantes as (
    select * from {{ ref('int_pequenos_cariocas_participantes') }}
),

participacao_membro as (
    select
        regexp_replace(cpf, r'\D', '') as cpf_norm,
        case
            when countif(status = 'Ativo') > 0 then 'Ativo'
            when countif(status = 'Inativo') > 0 then 'Inativo'
        end as status
    from participantes
    where cpf is not null and cpf != ''
    group by 1
),

participacao_rf as (
    select
        cpf_rf_cadun_formatado as cpf_norm,
        case
            when countif(status = 'Ativo') > 0 then 'Ativo'
            when countif(status = 'Inativo') > 0 then 'Inativo'
        end as status
    from participantes
    where cpf_rf_cadun_formatado is not null and cpf_rf_cadun_formatado != ''
    group by 1
)

select
    seqevopac,
    seqpac,
    id_familia,
    usuario as Usuario,
    cpf,
    nome_rf,
    cpf_rf,
    bairro as Bairro,
    nome_profissional,
    unidade,
    data_evolucao,
    formulario,
    coalesce(pm.status, prf.status, 'Não participante') as participacao_pic,
    protocolo_lista,
    busca_ativa_data,
    busca_ativa_tipo_lista,
    busca_ativa_familia_localizada,
    motivo_nao_localizado_ou_agendado_lista,
    agendamento_conseguiu_realizar,
    agendamento_data,
    atualizacao_cadunico_foi_atualizado,
    atualizacao_cadunico_data_lista,
    atualizacao_cadunico_motivo,
    documentacao_opcao_selecionada,
    alimentacao_outros_detalhado,
    encaminhamentos_smas,
    documentacao_civil_documentacao,
    documentacao_civil_filiacao,
    documentacao_civil_filiacao_completa,
    documentacao_civil_interesse,
    documentacao_civil_encaminhamentos,
    tipo_atendimento,
    cast(cas as string) as CAS,
    case
        when lower(trim(busca_ativa_tipo_lista[safe_offset(0)])) = 'domicílio'
             and lower(trim(busca_ativa_familia_localizada)) = 'sim' then 1
        else 0
    end as tabela_busca_domicilio_sucesso,
    case
        when lower(trim(motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) = 'endereço desatualizado' then 1
        else 0
    end as tabela_busca_motivo_endereco,
    case
        when busca_ativa_familia_localizada = 'Não'
             and motivo_nao_localizado_ou_agendado_lista[safe_offset(0)] = '' then 1
        else 0
    end as tabela_busca_motivo_nao_informado,
    case
        when lower(trim(motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) in (
            'óbito', 'recusa', 'pessoa hospitalizada', 'pessoa privada de liberdade',
            'outros', 'mudança de município'
        ) then 1
        else 0
    end as tabela_busca_motivo_outros,
    case
        when lower(trim(motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) = 'ligação não atendida / ligação não completada' then 1
        else 0
    end as tabela_busca_motivo_telefone,
    case
        when lower(trim(motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) = 'número de telefone não pertence a pessoa' then 1
        else 0
    end as tabela_busca_motivo_telefone2,
    case
        when lower(trim(busca_ativa_tipo_lista[safe_offset(0)])) = 'por telefone'
             and lower(trim(busca_ativa_familia_localizada)) = 'sim' then 1
        else 0
    end as tabela_busca_telefone_sucesso,
    case
        when lower(trim(formulario)) = '1. pequenos cariocas - busca ativa' then 1
        else 0
    end as tabela_formulario_busca_ativa,
    concat(email_cas, ',', email_unidade, ',', email_filtro) as email
from base
left join participacao_membro as pm
    on base.cpf_norm = pm.cpf_norm
left join participacao_rf as prf
    on base.cpf_rf_norm = prf.cpf_norm
