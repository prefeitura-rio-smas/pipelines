{{ config(materialized='table', tags=['pequenos_cariocas', 'daily']) }}

-- Camada Intermediate: participante do app Pequenos Cariocas (1 linha por membro)
-- enriquecido com a atribuição do prontuário em três visões:
--   familia: todas as evoluções agrupadas pelo CPF do RF (total da família);
--   membro : evoluções feitas no CPF do próprio participante (não-RF);
--   rf     : evoluções feitas no CPF do RF (valem para todas as crianças).
-- Reaproveita int_cadunico_membros_familia, seeds de território, dim_unidades
-- e int_pequenos_cariocas_evolucoes.
with endpoint as (
    select * from {{ ref('raw_iplan_pequenos_cariocas_endpoint_participante_listagem') }}
),

protocolo as (
    select * from {{ ref('raw_iplan_pequenos_cariocas_protocolo_estado_atual') }}
),

cadunico as (
    select * from {{ ref('int_cadunico_membros_familia') }}
),

rf as (
    select
        id_familia,
        nome,
        cpf,
        telefone_1,
        logradouro_completo,
        numero_logradouro,
        complemento,
        complemento_adicional,
        refencia_logradouro,
        unidade_territorial,
        data_particao
    from cadunico
    where parentesco_responsavel_familia = 'Pessoa Responsável pela Unidade Familiar - RF'
    qualify row_number() over (
        partition by id_familia
        order by data_atualizacao desc
    ) = 1
),

bairro_cras as (
    select * from {{ ref('mapa_bairro_cras') }}
),

base as (
    select
        app.id_familia,
        app.id_membro_familia,
        app.nome,
        app.sexo,
        app.nascimento_data,
        app.idade,
        app.subprefeitura,
        app.regiao_administrativa,
        app.bairro,
        app.grupo,
        pr.pic_grupo as grupo_detalhado,
        app.status,
        app.situacao,
        mapa.cras as nome_cras,
        pr.protocolo_secretaria,
        pr.protocolo_id,
        pr.protocolo_status,
        pr.protocolo_data_referencia,
        rf.nome as nome_rf_cadun,
        rf.unidade_territorial as unidade_territorial_cadun,
        rf.complemento as complemento_cadun,
        rf.complemento_adicional as complemento_adicional_cadun,
        rf.refencia_logradouro as refencia_logradouro_cadun,
        rf.data_particao as data_referencia_cadun,
        regexp_replace(doc.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf,
        regexp_replace(rf.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_rf_cadun,
        lpad(regexp_replace(rf.cpf, r'[^0-9]', ''), 11, '0') as cpf_rf_cadun_formatado,
        concat(
            '55',
            case
                when length(rf.telefone_1) = 10 and substr(rf.telefone_1, 3, 1) in ('2', '3', '4', '5') then rf.telefone_1
                when length(rf.telefone_1) = 10 and substr(rf.telefone_1, 3, 1) not in ('6', '7', '8', '9') then concat(substr(rf.telefone_1, 1, 2), '9', substr(rf.telefone_1, 3))
                when length(rf.telefone_1) = 11 and substr(rf.telefone_1, 3, 1) = '9' then rf.telefone_1
            end
        ) as telefone_cadun,
        trim(regexp_replace(concat(
            coalesce(rf.logradouro_completo, ''), ' ',
            coalesce(cast(rf.numero_logradouro as string), '')
        ), r'\s+', ' ')) as endereco_cadun
    from endpoint as app
    inner join bairro_cras as mapa
        on trim(app.bairro) = mapa.bairro
    left join cadunico as doc
        on app.id_membro_familia = doc.id_membro_familia
    left join rf
        on app.id_familia = rf.id_familia
    left join protocolo as pr
        on app.id_membro_familia = pr.id_membro_familia
    where
        pr.protocolo_secretaria = 'SMAS'
        and pr.protocolo_status != 'nao_aplica'
),

pequenos_cariocas as (
    select  -- noqa: ST06
        id_familia,
        cpf,
        id_membro_familia,
        nome,
        sexo,
        nascimento_data,
        idade,
        subprefeitura,
        regiao_administrativa,
        bairro,
        grupo,
        grupo_detalhado,
        status,
        situacao,
        nome_cras,
        protocolo_secretaria,
        max(protocolo_data_referencia) as protocolo_data_referencia,
        max(case when protocolo_id = 'smas_cadunico_atualizado' then protocolo_status end) as protocolo_cadunico_atualizado,
        max(case when protocolo_id = 'smas_acesso_cpf_certidao_nascimento' then protocolo_status end) as protocolo_acesso_cpf_certidao_nascimento,
        max(case when protocolo_id = 'smas_acesso_alimentacao' then protocolo_status end) as protocolo_acesso_alimentacao,
        nome_rf_cadun,
        cpf_rf_cadun,
        cpf_rf_cadun_formatado,
        telefone_cadun,
        unidade_territorial_cadun,
        endereco_cadun,
        complemento_cadun,
        complemento_adicional_cadun,
        refencia_logradouro_cadun
    from base
    group by
        id_familia, cpf, id_membro_familia, nome, sexo, nascimento_data, idade,
        subprefeitura, regiao_administrativa, bairro, grupo, grupo_detalhado,
        status, situacao, nome_cras, protocolo_secretaria, nome_rf_cadun,
        cpf_rf_cadun, cpf_rf_cadun_formatado, telefone_cadun,
        unidade_territorial_cadun, endereco_cadun, complemento_cadun,
        complemento_adicional_cadun, refencia_logradouro_cadun
),

filtro_email as (
    select
        lower(trim(unidade_atendimento)) as nome_unidade,
        max(email) as email_filtro
    from {{ ref('raw_sheets_filtro_email_prontuario') }}
    group by lower(trim(unidade_atendimento))
),

membro_base as (
    select
        p.*,
        m.cas,
        m.cas_fmt as nome_cas_fmt,
        m.email_cas,
        u.email_unidade,
        fe.email_filtro
    from pequenos_cariocas as p
    left join {{ ref('mapa_cras_cas') }} as m
        on p.nome_cras = m.cras
    left join {{ ref('dim_unidades') }} as u
        on p.nome_cras = u.nome_unidade
    left join filtro_email as fe
        on lower(trim(p.nome_cras)) = fe.nome_unidade
),

pront_atribuido as (
    select
        'familia' as origem,
        cpf_rf_norm as cpf,
        countif(formulario = '1. Pequenos Cariocas - Busca Ativa') as qtd_atendimentos_busca_ativa,
        countif(formulario = '2. Pequenos Cariocas - Agendamento de CadÚnico') as qtd_atendimentos_agendamento_cadun,
        countif(formulario = '3. Pequenos Cariocas - Atualização de CadÚnico') as qtd_atendimentos_atualizacao_cadun,
        countif(formulario = '4. Pequenos Cariocas - Acesso à documentação') as qtd_atendimentos_acesso_documentacao,
        countif(formulario = '5. Pequenos Cariocas - Acesso à alimentação - Famílias em Atenção') as qtd_atendimentos_acesso_alimentacao,
        max(nome_rf) as nome_rf,
        max(unidade) as unidade,
        min(case when busca_ativa_familia_localizada = 'Sim' then busca_ativa_data end) as busca_ativa_data_menor
    from {{ ref('int_pequenos_cariocas_evolucoes') }}
    where cpf_rf_norm is not null and cpf_rf_norm != ''
    group by cpf_rf_norm

    union all

    select
        'membro' as origem,
        cpf_norm as cpf,
        countif(formulario = '1. Pequenos Cariocas - Busca Ativa') as qtd_atendimentos_busca_ativa,
        countif(formulario = '2. Pequenos Cariocas - Agendamento de CadÚnico') as qtd_atendimentos_agendamento_cadun,
        countif(formulario = '3. Pequenos Cariocas - Atualização de CadÚnico') as qtd_atendimentos_atualizacao_cadun,
        countif(formulario = '4. Pequenos Cariocas - Acesso à documentação') as qtd_atendimentos_acesso_documentacao,
        countif(formulario = '5. Pequenos Cariocas - Acesso à alimentação - Famílias em Atenção') as qtd_atendimentos_acesso_alimentacao,
        max(nome_rf) as nome_rf,
        max(unidade) as unidade,
        min(case when busca_ativa_familia_localizada = 'Sim' then busca_ativa_data end) as busca_ativa_data_menor
    from {{ ref('int_pequenos_cariocas_evolucoes') }}
    where
        cpf_norm is not null
        and cpf_norm != ''
        and not eh_rf
    group by cpf_norm

    union all

    select
        'rf' as origem,
        cpf_rf_norm as cpf,
        countif(formulario = '1. Pequenos Cariocas - Busca Ativa') as qtd_atendimentos_busca_ativa,
        countif(formulario = '2. Pequenos Cariocas - Agendamento de CadÚnico') as qtd_atendimentos_agendamento_cadun,
        countif(formulario = '3. Pequenos Cariocas - Atualização de CadÚnico') as qtd_atendimentos_atualizacao_cadun,
        countif(formulario = '4. Pequenos Cariocas - Acesso à documentação') as qtd_atendimentos_acesso_documentacao,
        countif(formulario = '5. Pequenos Cariocas - Acesso à alimentação - Famílias em Atenção') as qtd_atendimentos_acesso_alimentacao,
        max(nome_rf) as nome_rf,
        max(unidade) as unidade,
        min(case when busca_ativa_familia_localizada = 'Sim' then busca_ativa_data end) as busca_ativa_data_menor
    from {{ ref('int_pequenos_cariocas_evolucoes') }}
    where
        cpf_rf_norm is not null
        and cpf_rf_norm != ''
        and eh_rf
    group by cpf_rf_norm
),

pront_familia as (
    select *
    from pront_atribuido
    where origem = 'familia'
),

pront_membro as (
    select *
    from pront_atribuido
    where origem = 'membro'
),

pront_rf as (
    select *
    from pront_atribuido
    where origem = 'rf'
),

final as (
    select  -- noqa: ST06
        j.*,
        case
            when pf.cpf is null then 'Família não atendida no Prontuário Carioca'
            else 'Família atendida no Prontuário Carioca'
        end as atendimento_prontuario,
        pf.unidade as unidade_prontuario,
        pf.nome_rf as nome_prontuario_rf,
        pf.cpf as cpf_prontuario_rf,
        pf.busca_ativa_data_menor,
        coalesce(pm.qtd_atendimentos_busca_ativa, 0) + coalesce(pr.qtd_atendimentos_busca_ativa, 0) as qtd_atendimentos_busca_ativa,
        coalesce(pm.qtd_atendimentos_agendamento_cadun, 0) + coalesce(pr.qtd_atendimentos_agendamento_cadun, 0) as qtd_atendimentos_agendamento_cadun,
        coalesce(pm.qtd_atendimentos_atualizacao_cadun, 0) + coalesce(pr.qtd_atendimentos_atualizacao_cadun, 0) as qtd_atendimentos_atualizacao_cadun,
        coalesce(pm.qtd_atendimentos_acesso_documentacao, 0) + coalesce(pr.qtd_atendimentos_acesso_documentacao, 0) as qtd_atendimentos_acesso_documentacao,
        coalesce(pm.qtd_atendimentos_acesso_alimentacao, 0) + coalesce(pr.qtd_atendimentos_acesso_alimentacao, 0) as qtd_atendimentos_acesso_alimentacao,
        (
            coalesce(pm.qtd_atendimentos_busca_ativa, 0)
            + coalesce(pm.qtd_atendimentos_agendamento_cadun, 0)
            + coalesce(pm.qtd_atendimentos_atualizacao_cadun, 0)
            + coalesce(pm.qtd_atendimentos_acesso_documentacao, 0)
            + coalesce(pm.qtd_atendimentos_acesso_alimentacao, 0)
            + coalesce(pr.qtd_atendimentos_busca_ativa, 0)
            + coalesce(pr.qtd_atendimentos_agendamento_cadun, 0)
            + coalesce(pr.qtd_atendimentos_atualizacao_cadun, 0)
            + coalesce(pr.qtd_atendimentos_acesso_documentacao, 0)
            + coalesce(pr.qtd_atendimentos_acesso_alimentacao, 0)
        ) as qtd_atendimentos_pic,
        (
            coalesce(pm.qtd_atendimentos_busca_ativa, 0)
            + coalesce(pm.qtd_atendimentos_agendamento_cadun, 0)
            + coalesce(pm.qtd_atendimentos_atualizacao_cadun, 0)
            + coalesce(pm.qtd_atendimentos_acesso_documentacao, 0)
            + coalesce(pm.qtd_atendimentos_acesso_alimentacao, 0)
        ) as qtd_atendimentos_proprios,
        (
            coalesce(pr.qtd_atendimentos_busca_ativa, 0)
            + coalesce(pr.qtd_atendimentos_agendamento_cadun, 0)
            + coalesce(pr.qtd_atendimentos_atualizacao_cadun, 0)
            + coalesce(pr.qtd_atendimentos_acesso_documentacao, 0)
            + coalesce(pr.qtd_atendimentos_acesso_alimentacao, 0)
        ) as qtd_atendimentos_rf,
        (
            coalesce(pf.qtd_atendimentos_busca_ativa, 0)
            + coalesce(pf.qtd_atendimentos_agendamento_cadun, 0)
            + coalesce(pf.qtd_atendimentos_atualizacao_cadun, 0)
            + coalesce(pf.qtd_atendimentos_acesso_documentacao, 0)
            + coalesce(pf.qtd_atendimentos_acesso_alimentacao, 0)
        ) as qtd_atendimentos_familia,
        case when pm.cpf is null then 0 else 1 end as atendimento_proprio,
        case when pr.cpf is null then 0 else 1 end as atendimento_rf
    from membro_base as j
    left join pront_familia as pf
        on j.cpf_rf_cadun_formatado = pf.cpf
    left join pront_membro as pm
        on regexp_replace(j.cpf, r'\D', '') = pm.cpf
    left join pront_rf as pr
        on j.cpf_rf_cadun_formatado = pr.cpf
)

select * from final
