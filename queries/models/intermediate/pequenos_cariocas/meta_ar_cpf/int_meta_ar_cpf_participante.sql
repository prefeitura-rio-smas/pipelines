{{ config(materialized='ephemeral', tags=['meta_ar_cpf']) }}

with app as (
    select * from {{ ref('raw_iplan_endpoint') }}
),
part as (
    select * from {{ ref('raw_iplan_participantes') }}
),
membros as (
    select distinct id_familia
    from {{ ref('raw_identificacao_primeira_pessoa') }}
    where data_particao <= date '{{ var("data_corte_membros", "2026-09-30") }}'
      and estado_cadastral = 'Cadastrado'
),
rf as (
    select id_familia, id_membro_familia, nome, data_particao
    from {{ ref('raw_identificacao_primeira_pessoa') }}
    where data_particao = (select max(data_particao) from {{ ref('raw_identificacao_primeira_pessoa') }})
      and parentesco_responsavel_familia = 'Pessoa Responsável pela Unidade Familiar - RF'
      and estado_cadastral = 'Cadastrado'
),
doc as (
    select id_familia, id_membro_familia, cpf
    from {{ ref('raw_documento_pessoa') }}
    where data_particao = (select max(data_particao) from {{ ref('raw_documento_pessoa') }})
),
tel as (
    select id_familia,
           coalesce(contato_ddd, '-') as contato_ddd,
           coalesce(regexp_replace(contato_telefone, r'^0+', ''), '-') as contato_telefone
    from {{ ref('raw_contato') }}
    where data_particao = (select max(data_particao) from {{ ref('raw_contato') }})
),
en as (
    select id_familia, condicao_cadastro, data_atualizacao, id_unidade_territorial,
           coalesce(unidade_territorial, localidade) as unidade_territorial, localidade,
           trim(regexp_replace(concat(coalesce(tipo_logradouro, ''), ' ',
             coalesce(titulo_logradouro, ''), ' ', coalesce(logradouro, ''), ' ',
             coalesce(cast(numero_logradouro as string), '')), r'\s+', ' ')) as endereco,
           complemento, complemento_adicional, refencia_logradouro, data_particao
    from {{ ref('raw_identificacao_controle') }}
    where data_particao = (select max(data_particao) from {{ ref('raw_identificacao_controle') }})
      and estado_cadastro = 'Cadastrado'
),
utl as (
    select * from {{ source('cadunico_staging', 'cod_utl_cas_bairro') }}
)
select
    app.id_familia,
    regexp_replace(app.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_pic,
    regexp_replace(doc.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_cadun,
    app.id_membro_familia,
    app.nome,
    app.sexo,
    app.nascimento_data,
    app.idade,
    app.subprefeitura,
    app.regiao_administrativa,
    cast(null as string) as bairro,
    app.grupo,
    part.pic.grupo as grupo_detalhado,
    app.status,
    coalesce(
        case app.id_membro_familia
            when '00308700586' then '04ª CAS'
            when '00317353358' then '04ª CAS'
            when '00314779188' then '05ª CAS'
            when '00294706135' then '06ª CAS'
        end,
        case
            when utl.cas is null then (
                select max(case ub.cas
                    when '01' then '01ª CAS' when '02' then '02ª CAS'
                    when '03' then '03ª CAS' when '04' then '04ª CAS'
                    when '05' then '05ª CAS' when '06' then '06ª CAS'
                    when '07' then '07ª CAS' when '08' then '08ª CAS'
                    when '09' then '09ª CAS' when '10' then '10ª CAS'
                    else 'Não Informado' end)
                from {{ source('cadunico_staging', 'cod_utl_cas_bairro') }} ub
                where trim(regexp_replace(normalize(upper(ub.utl_descricao), nfd), r'\pM', ''))
                    = trim(regexp_replace(normalize(upper(en.unidade_territorial), nfd), r'\pM', ''))
            )
            when utl.cas = '01' then '01ª CAS' when utl.cas = '02' then '02ª CAS'
            when utl.cas = '03' then '03ª CAS' when utl.cas = '04' then '04ª CAS'
            when utl.cas = '05' then '05ª CAS' when utl.cas = '06' then '06ª CAS'
            when utl.cas = '07' then '07ª CAS' when utl.cas = '08' then '08ª CAS'
            when utl.cas = '09' then '09ª CAS' when utl.cas = '10' then '10ª CAS'
            else 'Não Informado'
        end
    ) as cas,
    p.protocolo_secretaria,
    p.protocolo_id,
    p.protocolo_descricao,
    p.protocolo_status,
    p.protocolo_data_referencia as protocolo_data_referencia,
    case when en.condicao_cadastro like '%Desatualizado%' then 'Desatualizado' else 'Atualizado' end as condicao_cadastro_cadun,
    en.data_atualizacao as data_atualizacao_cadun,
    rf.nome as nome_rf_cadun,
    regexp_replace(doc_rf.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_rf_cadun,
    concat('55', tel.contato_ddd, case
        when length(tel.contato_telefone) = 8 and substr(tel.contato_telefone, 1, 1) in ('2','3','4','5') then tel.contato_telefone
        when length(tel.contato_telefone) = 8 and substr(tel.contato_telefone, 1, 1) not in ('6','7','8','9') then concat('9', tel.contato_telefone)
        when length(tel.contato_telefone) = 9 and substr(tel.contato_telefone, 1, 1) = '9' then tel.contato_telefone
        else null end) as telefone_cadun,
    utl.bairro as bairro_cadun,
    en.unidade_territorial as unidade_territorial_cadun,
    en.endereco as endereco_cadun,
    en.complemento as complemento_cadun,
    en.complemento_adicional as complemento_adicional_cadun,
    en.refencia_logradouro as refencia_logradouro_cadun,
    rf.data_particao as data_particao_cadun,
    app.status_inativo_motivo,
    part.pic.data_ingresso as data_ingresso,
    app.situacao,
    (select max(data_particao) from {{ ref('raw_identificacao_primeira_pessoa') }}) as data_particao,
    (select max(data_particao) from {{ ref('raw_identificacao_primeira_pessoa') }}) as data_base_cadunico,
    current_date() as data_referencia_participante
from app
left join {{ ref('raw_iplan_protocolo') }} p
       on app.id_membro_familia = p.id_membro_familia
      and p.protocolo_id = 'smas_acesso_cpf_certidao_nascimento'
left join part on app.id_membro_familia = part.id_membro_familia
left join rf on app.id_familia = rf.id_familia
left join doc on app.id_membro_familia = doc.id_membro_familia
left join doc doc_rf on rf.id_membro_familia = doc_rf.id_membro_familia
left join tel on app.id_familia = tel.id_familia
left join en on app.id_familia = en.id_familia
left join utl on en.id_unidade_territorial = utl.utl_codigo
left join membros mb on app.id_familia = mb.id_familia
where app.status = 'Ativo'
  and mb.id_familia is not null
