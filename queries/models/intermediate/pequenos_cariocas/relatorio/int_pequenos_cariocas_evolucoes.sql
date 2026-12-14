{{ config(materialized='table', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Intermediate: evoluções do instrumento Pequenos Cariocas (código 20).
-- O pivot de cada formulário vem do macro extrair_formulario (core), que recebe
-- a evolução + o título do formulário + a lista de campos. Aqui só ficam o
-- recorte (10 CRAS), a padronização do rótulo e o join com as entidades core.
-- Grão: 1 linha por evolução familiar (id_evolucao).
with base as (
    select
        e.id_evolucao,
        e.id_familia,
        e.id_unidade,
        e.id_profissional,
        e.data_evolucao,
        un.nome_unidade,
        un.email_unidade,
        coalesce(e.id_usuario, e.id_paciente_familia) as id_usuario,
        trim(regexp_extract(e.descricao_evolucao, r'(?i)<h3[^>]*>(.*?)</h3>')) as formulario
    from {{ ref('int_evolucoes') }} as e
    inner join {{ ref('dim_unidades') }} as un
        on e.id_unidade = un.id_unidade
    where
        e.origem_modulo = 'familia'
        and e.codigo_abrangencia in (20, 24)
        and e.id_familia is not null
        and e.descricao_evolucao like '%<h3>%'
        and e.data_cancelamento is null
        and un.nome_unidade in (select mc.cras from {{ ref('mapa_cras_cas') }} as mc)
),

busca_ativa as (
    {{ extrair_formulario(
        source_relation = ref('int_evolucoes'),
        group_cols = ['id_evolucao'],
        codigo_abrangencia = 20,
        titulo_formulario = '1. Pequenos Cariocas - Busca Ativa',
        campos = [
            {'label': '%Protocolo violado%', 'col': 'protocolo_lista', 'type': 'array'},
            {'label': '%Data em que a Busca Ativa%', 'col': 'busca_ativa_data'},
            {'label': '%Tipo de busca ativa%', 'col': 'busca_ativa_tipo_lista', 'type': 'array'},
            {'label': '%Família localizada%', 'col': 'busca_ativa_familia_localizada'},
            {'label': '%Se não, por quê%', 'col': 'motivo_nao_localizado_ou_agendado_lista', 'type': 'array'}
        ]
    ) }}
),

agendamento as (
    {{ extrair_formulario(
        source_relation = ref('int_evolucoes'),
        group_cols = ['id_evolucao'],
        codigo_abrangencia = 20,
        titulo_formulario = '2. Pequenos Cariocas - Agendamento de CadÚnico',
        campos = [
            {'label': '%conseguiu realizar o agendamento%', 'col': 'agendamento_conseguiu_realizar'},
            {'label': '%qual a data do agendamento%', 'col': 'agendamento_data'}
        ]
    ) }}
),

atualizacao as (
    {{ extrair_formulario(
        source_relation = ref('int_evolucoes'),
        group_cols = ['id_evolucao'],
        codigo_abrangencia = 20,
        titulo_formulario = '3. Pequenos Cariocas - Atualização de CadÚnico',
        campos = [
            {'label': '%O CadÚnico foi atualizado%', 'col': 'atualizacao_cadunico_foi_atualizado'},
            {'label': '%qual foi a data de atualização%', 'col': 'atualizacao_cadunico_data_lista'},
            {'label': '%por que não atualizou%', 'col': 'atualizacao_cadunico_motivo', 'type': 'array'}
        ]
    ) }}
),

documentacao as (
    {{ extrair_formulario(
        source_relation = ref('int_evolucoes'),
        group_cols = ['id_evolucao'],
        codigo_abrangencia = 20,
        titulo_formulario = '4. Pequenos Cariocas - Acesso à documentação',
        campos = [
            {'label': '%Selecione uma opção%', 'col': 'documentacao_opcao_selecionada'}
        ]
    ) }}
),

alimentacao as (
    {{ extrair_formulario(
        source_relation = ref('int_evolucoes'),
        group_cols = ['id_evolucao'],
        codigo_abrangencia = 20,
        titulo_formulario = '5. Pequenos Cariocas - Acesso à alimentação - Famílias em Atenção',
        campos = [
            {'label': '%Outros%', 'col': 'alimentacao_outros_detalhado'},
            {'label': '%Encaminhamentos%', 'col': 'encaminhamentos_smas'}
        ]
    ) }}
),

documentacao_civil as (
    {{ extrair_formulario(
        source_relation = ref('int_evolucoes'),
        group_cols = ['id_evolucao'],
        codigo_abrangencia = 24,
        titulo_formulario = 'Documentação Civil',
        campos = [
            {'label': 'Documentação', 'col': 'documentacao_civil_documentacao'},
            {'label': 'Filiação', 'col': 'documentacao_civil_filiacao'},
            {'label': '%Filiação completa na certidão%', 'col': 'documentacao_civil_filiacao_completa', 'type': 'boolean', 'true_value': 'Sim'},
            {'label': '%Há interesse%', 'col': 'documentacao_civil_interesse', 'type': 'boolean', 'true_value': 'Sim'},
            {'label': '%Encaminhamentos%', 'col': 'documentacao_civil_encaminhamentos', 'type': 'array_agg'}
        ]
    ) }}
),

profissionais as (
    select
        id_profissional,
        nome
    from {{ ref('int_profissionais') }}
),

filtro_email as (
    select
        lower(trim(unidade_atendimento)) as nome_unidade,
        max(email) as email_filtro
    from {{ ref('raw_sheets_filtro_email_prontuario') }}
    group by lower(trim(unidade_atendimento))
),

final as (
    select  -- noqa: ST06
        b.id_evolucao as seqevopac,
        b.id_usuario as seqpac,
        b.id_familia,
        b.id_usuario = f.id_usuario_responsavel as eh_rf,
        u.nome as usuario,
        regexp_replace(u.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf,
        regexp_replace(u.cpf, r'\D', '') as cpf_norm,
        f.nome_responsavel as nome_rf,
        regexp_replace(rf.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_rf,
        regexp_replace(rf.cpf, r'\D', '') as cpf_rf_norm,
        u.bairro,
        p.nome as nome_profissional,
        b.nome_unidade as unidade,
        b.data_evolucao,
        b.formulario,
        case
            when b.formulario = '1. Pequenos Cariocas - Busca Ativa' then 'Busca Ativa'
            when b.formulario = '2. Pequenos Cariocas - Agendamento de CadÚnico' then 'Agendamento de CadÚnico'
            when b.formulario = '3. Pequenos Cariocas - Atualização de CadÚnico' then 'Atualização de CadÚnico'
            when b.formulario = '4. Pequenos Cariocas - Acesso à documentação' then 'Acesso à documentação'
            when b.formulario = '5. Pequenos Cariocas - Acesso à alimentação - Famílias em Atenção' then 'Acesso à alimentação'
            when b.formulario = 'Documentação Civil' then 'Documentação Civil'
            else 'Verificar'
        end as tipo_atendimento,
        ba.protocolo_lista,
        ba.busca_ativa_data,
        ba.busca_ativa_tipo_lista,
        ba.busca_ativa_familia_localizada,
        ba.motivo_nao_localizado_ou_agendado_lista,
        ag.agendamento_conseguiu_realizar,
        ag.agendamento_data,
        atu.atualizacao_cadunico_foi_atualizado,
        atu.atualizacao_cadunico_data_lista,
        atu.atualizacao_cadunico_motivo,
        doc.documentacao_opcao_selecionada,
        ali.alimentacao_outros_detalhado,
        ali.encaminhamentos_smas,
        nullif(dc.documentacao_civil_documentacao, 'undefined') as documentacao_civil_documentacao,
        nullif(dc.documentacao_civil_filiacao, 'undefined') as documentacao_civil_filiacao,
        dc.documentacao_civil_filiacao_completa,
        dc.documentacao_civil_interesse,
        dc.documentacao_civil_encaminhamentos,
        m.cas,
        m.cas_fmt,
        m.email_cas,
        b.email_unidade,
        fe.email_filtro
    from base as b
    inner join {{ ref('dim_usuarios') }} as u
        on b.id_usuario = u.id_usuario
    left join {{ ref('dim_familias') }} as f
        on b.id_familia = f.id_familia
    left join {{ ref('dim_usuarios') }} as rf
        on f.id_usuario_responsavel = rf.id_usuario
    left join profissionais as p
        on b.id_profissional = p.id_profissional
    left join busca_ativa as ba
        on b.id_evolucao = ba.id_evolucao
    left join agendamento as ag
        on b.id_evolucao = ag.id_evolucao
    left join atualizacao as atu
        on b.id_evolucao = atu.id_evolucao
    left join documentacao as doc
        on b.id_evolucao = doc.id_evolucao
    left join alimentacao as ali
        on b.id_evolucao = ali.id_evolucao
    left join documentacao_civil as dc
        on b.id_evolucao = dc.id_evolucao
    left join {{ ref('mapa_cras_cas') }} as m
        on b.nome_unidade = m.cras
    left join filtro_email as fe
        on lower(trim(b.nome_unidade)) = fe.nome_unidade
)

select * from final
