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

select  -- noqa: ST06
    base.seqevopac,
    base.seqpac,
    base.id_familia,
    base.usuario as `Usuario`,
    base.cpf,
    base.nome_rf,
    base.cpf_rf,
    base.bairro as `Bairro`,
    base.nome_profissional,
    base.unidade,
    base.data_evolucao,
    base.formulario,
    coalesce(pm.status, prf.status, 'Não participante') as participacao_pic,
    base.protocolo_lista,
    base.busca_ativa_data,
    base.busca_ativa_tipo_lista,
    base.busca_ativa_familia_localizada,
    base.motivo_nao_localizado_ou_agendado_lista,
    base.agendamento_conseguiu_realizar,
    base.agendamento_data,
    base.atualizacao_cadunico_foi_atualizado,
    base.atualizacao_cadunico_data_lista,
    base.atualizacao_cadunico_motivo,
    base.documentacao_opcao_selecionada,
    base.alimentacao_outros_detalhado,
    base.encaminhamentos_smas,
    base.documentacao_civil_documentacao,
    base.documentacao_civil_filiacao,
    base.documentacao_civil_filiacao_completa,
    base.documentacao_civil_interesse,
    base.documentacao_civil_encaminhamentos,
    base.tipo_atendimento,
    cast(base.cas as string) as CAS,  -- noqa: CP02
    case
        when
            lower(trim(base.busca_ativa_tipo_lista[safe_offset(0)])) = 'domicílio'
            and lower(trim(base.busca_ativa_familia_localizada)) = 'sim'
            then 1
        else 0
    end as tabela_busca_domicilio_sucesso,
    case
        when lower(trim(base.motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) = 'endereço desatualizado' then 1
        else 0
    end as tabela_busca_motivo_endereco,
    case
        when
            base.busca_ativa_familia_localizada = 'Não'
            and base.motivo_nao_localizado_ou_agendado_lista[safe_offset(0)] = ''
            then 1
        else 0
    end as tabela_busca_motivo_nao_informado,
    case
        when lower(trim(base.motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) in (
            'óbito', 'recusa', 'pessoa hospitalizada', 'pessoa privada de liberdade',
            'outros', 'mudança de município'
        ) then 1
        else 0
    end as tabela_busca_motivo_outros,
    case
        when lower(trim(base.motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) = 'ligação não atendida / ligação não completada' then 1
        else 0
    end as tabela_busca_motivo_telefone,
    case
        when lower(trim(base.motivo_nao_localizado_ou_agendado_lista[safe_offset(0)])) = 'número de telefone não pertence a pessoa' then 1
        else 0
    end as tabela_busca_motivo_telefone2,
    case
        when
            lower(trim(base.busca_ativa_tipo_lista[safe_offset(0)])) = 'por telefone'
            and lower(trim(base.busca_ativa_familia_localizada)) = 'sim'
            then 1
        else 0
    end as tabela_busca_telefone_sucesso,
    case
        when lower(trim(base.formulario)) = '1. pequenos cariocas - busca ativa' then 1
        else 0
    end as tabela_formulario_busca_ativa,
    concat(base.email_cas, ',', base.email_unidade, ',', base.email_filtro) as email
from base
left join participacao_membro as pm
    on base.cpf_norm = pm.cpf_norm
left join participacao_rf as prf
    on base.cpf_rf_norm = prf.cpf_norm
