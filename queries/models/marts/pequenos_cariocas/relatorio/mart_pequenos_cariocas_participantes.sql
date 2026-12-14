{{ config(materialized='table', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Mart: relatório Pequenos Cariocas no grão do participante.
-- 1 linha por membro do app (id_membro_familia), com atribuição do prontuário
-- (próprios x RF x família), Documentação Civil da família e disparos.
with pic as (
    select * from {{ ref('int_pequenos_cariocas_participantes') }}
),

doc_civil as (
    select
        cpf_rf_norm as cpf_rf,
        data_evolucao as documentacao_civil_data,
        documentacao_civil_documentacao,
        documentacao_civil_filiacao,
        documentacao_civil_filiacao_completa,
        documentacao_civil_interesse,
        documentacao_civil_encaminhamentos
    from {{ ref('int_pequenos_cariocas_evolucoes') }}
    where
        formulario = 'Documentação Civil'
        and cpf_rf_norm is not null
        and cpf_rf_norm != ''
    qualify row_number() over (
        partition by cpf_rf_norm
        order by data_evolucao desc, seqevopac desc
    ) = 1
),

chatbot as (
    select * from {{ ref('int_chatbot_disparos') }}
    where nome_hsm = 'smas_pequenos_cariocas_cadunico_atualizado'
),

alvo_disparo as (
    select
        id_membro_familia,
        id_familia,
        cpf_rf_cadun_formatado as cpf_rf_norm,
        regexp_replace(coalesce(cpf, ''), r'\D', '') as cpf_norm
    from pic
    where protocolo_cadunico_atualizado = 'irregular'
),

receptores as (
    select distinct
        a.id_familia,
        d.id_disparo,
        d.mensagem_datahora,
        d.status_entrega,
        d.indicador_falha,
        d.falha_tipo,
        d.foi_entregue,
        d.foi_lida,
        d.foi_respondida
    from alvo_disparo as a
    inner join chatbot as d
        on a.cpf_norm = d.cpf or a.cpf_rf_norm = d.cpf
),

familia_disparo as (
    select
        id_familia,
        count(distinct id_disparo) as disparo_total_quantidade,
        countif(foi_respondida) as disparo_respondidos_quantidade,
        countif(foi_entregue or foi_lida) as disparo_recebidos_quantidade,
        countif(indicador_falha) as disparo_falhas_quantidade,
        countif(status_entrega = 'sent') as disparo_enviados_sem_confirmacao_quantidade,
        max(mensagem_datahora) as disparo_ultimo_datahora
    from receptores
    group by id_familia
)

select  -- noqa: ST06
    j.id_familia,
    j.cpf,
    j.id_membro_familia,
    j.nome,
    j.sexo,
    j.nascimento_data,
    j.idade,
    j.subprefeitura,
    j.regiao_administrativa,
    j.bairro,
    j.grupo,
    j.grupo_detalhado,
    j.status,
    j.situacao,
    j.nome_cas_fmt as nome_cas,
    j.nome_cras,
    j.protocolo_secretaria,
    j.protocolo_data_referencia,
    j.protocolo_cadunico_atualizado,
    j.protocolo_acesso_cpf_certidao_nascimento,
    j.protocolo_acesso_alimentacao,
    case
        when
            j.protocolo_cadunico_atualizado = 'irregular'
            or j.protocolo_acesso_cpf_certidao_nascimento = 'irregular'
            or j.protocolo_acesso_alimentacao = 'irregular'
            then 'irregular'
        when
            j.protocolo_cadunico_atualizado = 'atencao'
            or j.protocolo_acesso_cpf_certidao_nascimento = 'atencao'
            or j.protocolo_acesso_alimentacao = 'atencao'
            then 'atencao'
        else 'regular'
    end as protocolos_smas,
    j.atendimento_prontuario,
    j.unidade_prontuario,
    j.nome_prontuario_rf,
    j.cpf_prontuario_rf,
    j.busca_ativa_data_menor,
    j.qtd_atendimentos_busca_ativa,
    j.qtd_atendimentos_agendamento_cadun,
    j.qtd_atendimentos_atualizacao_cadun,
    j.qtd_atendimentos_acesso_documentacao,
    j.qtd_atendimentos_acesso_alimentacao,
    j.qtd_atendimentos_pic,
    j.qtd_atendimentos_proprios,
    j.qtd_atendimentos_rf,
    j.qtd_atendimentos_familia,
    j.atendimento_proprio,
    j.atendimento_rf,
    dc.documentacao_civil_data,
    dc.documentacao_civil_documentacao,
    dc.documentacao_civil_filiacao,
    dc.documentacao_civil_filiacao_completa,
    dc.documentacao_civil_interesse,
    dc.documentacao_civil_encaminhamentos,
    j.nome_rf_cadun,
    j.cpf_rf_cadun,
    j.telefone_cadun,
    j.unidade_territorial_cadun,
    j.endereco_cadun,
    j.complemento_cadun,
    j.complemento_adicional_cadun,
    j.refencia_logradouro_cadun,
    case
        when j.protocolo_cadunico_atualizado != 'irregular' then 'Padrão'
        when coalesce(f.disparo_respondidos_quantidade, 0) > 0 then 'Faixa 3 - recebeu mensagem e interagiu'
        when coalesce(f.disparo_recebidos_quantidade, 0) > 0 then 'Faixa 2 - recebeu mensagem, mas não interagiu'
        else 'Faixa 1 - não recebeu mensagem'
    end as prioridade_busca_ativa_cadunico,
    case
        when j.protocolo_cadunico_atualizado != 'irregular' then null
        when coalesce(f.disparo_respondidos_quantidade, 0) > 0 then 3
        when coalesce(f.disparo_recebidos_quantidade, 0) > 0 then 2
        else 1
    end as prioridade_busca_ativa_cadunico_nivel,
    case
        when j.protocolo_cadunico_atualizado != 'irregular' then null
        when coalesce(f.disparo_respondidos_quantidade, 0) > 0 then 'respondeu'
        when coalesce(f.disparo_recebidos_quantidade, 0) > 0 then 'recebeu_sem_resposta'
        when coalesce(f.disparo_falhas_quantidade, 0) > 0 then 'falha_disparo'
        when coalesce(f.disparo_enviados_sem_confirmacao_quantidade, 0) > 0 then 'enviado_sem_confirmacao'
        else 'sem_disparo'
    end as prioridade_motivo,
    coalesce(f.disparo_total_quantidade, 0) as disparo_total_quantidade,
    coalesce(f.disparo_recebidos_quantidade, 0) as disparo_recebidos_quantidade,
    coalesce(f.disparo_respondidos_quantidade, 0) as disparo_respondidos_quantidade,
    coalesce(f.disparo_falhas_quantidade, 0) as disparo_falhas_quantidade,
    f.disparo_ultimo_datahora,
    concat(
        j.email_cas, ',', j.email_unidade, ',', j.email_filtro,
        -- TEMPORARIO: acesso manual da gabriela.leite nas RAs Meier e Iraja (remover depois)
        case
            when regexp_contains(
                lower(translate(
                    trim(j.regiao_administrativa),
                    'áàâãäéèêëíìîïóòôõöúùûüçÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇ',
                    'aaaaaeeeeiiiiooooouuuucAAAAAEEEEIIIIOOOOOUUUUC'
                )),
                r'(meier|iraja)$'
            ) then ',gabriela.leite@prefeitura.rio'
            else ''
        end
    ) as email
from pic as j
left join doc_civil as dc
    on j.cpf_rf_cadun_formatado = dc.cpf_rf
left join familia_disparo as f
    on j.id_familia = f.id_familia
