{{ config(materialized='ephemeral', tags=['meta_ar_cpf']) }}

with membros as (

    select * from {{ ref('int_meta_ar_cpf__membros') }}

),

rf as (

    select
        id_familia,
        id_membro_familia,
        nome,
        data_particao
    from {{ ref('raw_identificacao_primeira_pessoa') }}
    where
        parentesco_responsavel_familia = 'Pessoa Responsável pela Unidade Familiar - RF'
        and estado_cadastral = 'Cadastrado'

),

doc as (

    select
        id_membro_familia,
        cpf
    from {{ ref('raw_documento_pessoa') }}

),

tel as (

    select
        id_familia,
        coalesce(contato_ddd, '-') as contato_ddd,
        coalesce(regexp_replace(contato_telefone, r'^0+', ''), '-') as contato_telefone
    from {{ ref('raw_contato') }}

),

en as (

    select
        id_familia,
        condicao_cadastro,
        data_atualizacao,
        id_unidade_territorial,
        localidade,
        complemento,
        complemento_adicional,
        refencia_logradouro,
        data_particao,
        coalesce(unidade_territorial, localidade) as unidade_territorial,
        trim(
            regexp_replace(
                concat(
                    coalesce(tipo_logradouro, ''), ' ',
                    coalesce(titulo_logradouro, ''), ' ',
                    coalesce(logradouro, ''), ' ',
                    coalesce(cast(numero_logradouro as string), '')
                ),
                r'\s+',
                ' '
            )
        ) as endereco
    from {{ ref('raw_identificacao_controle') }}
    where estado_cadastro = 'Cadastrado'

),

utl as (

    select * from {{ source('cadunico_staging', 'cod_utl_cas_bairro') }}

),

utl_norm as (

    select
        trim(regexp_replace(normalize(upper(utl_descricao), nfd), r'\pM', '')) as utl_descricao_norm,
        max(
            case cas
                when '01' then '01ª CAS' when '02' then '02ª CAS'
                when '03' then '03ª CAS' when '04' then '04ª CAS'
                when '05' then '05ª CAS' when '06' then '06ª CAS'
                when '07' then '07ª CAS' when '08' then '08ª CAS'
                when '09' then '09ª CAS' when '10' then '10ª CAS'
                else 'Não Informado'
            end
        ) as cas
    from {{ source('cadunico_staging', 'cod_utl_cas_bairro') }}
    group by utl_descricao_norm

),

cas_override as (

    select
        id_membro_familia,
        cas
    from {{ source('pequenos_cariocas', 'meta_ar_cpf_cas_override') }}

)

select
    m.id_familia,
    m.id_membro_familia,
    en.data_atualizacao as data_atualizacao_cadun,
    rf.nome as nome_rf_cadun,
    utl.bairro as bairro_cadun,
    en.unidade_territorial as unidade_territorial_cadun,
    en.endereco as endereco_cadun,
    en.complemento as complemento_cadun,
    en.complemento_adicional as complemento_adicional_cadun,
    en.refencia_logradouro as refencia_logradouro_cadun,
    rf.data_particao as data_particao_cadun,
    regexp_replace(doc.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_cadun,
    coalesce(
        nullif(trim(cas_override.cas), ''),
        case
            when nullif(trim(utl.cas), '') is not null
                then
                    case utl.cas
                        when '01' then '01ª CAS' when '02' then '02ª CAS'
                        when '03' then '03ª CAS' when '04' then '04ª CAS'
                        when '05' then '05ª CAS' when '06' then '06ª CAS'
                        when '07' then '07ª CAS' when '08' then '08ª CAS'
                        when '09' then '09ª CAS' when '10' then '10ª CAS'
                    end
            else nullif(trim(utl_norm.cas), '')
        end
    ) as cas,
    case when en.condicao_cadastro like '%Desatualizado%' then 'Desatualizado' else 'Atualizado' end as condicao_cadastro_cadun,
    regexp_replace(doc_rf.cpf, r'(\d{3})(\d{3})(\d{3})(\d{2})', r'\1.\2.\3-\4') as cpf_rf_cadun,
    concat(
        '55',
        tel.contato_ddd,
        case
            when length(tel.contato_telefone) = 8 and substr(tel.contato_telefone, 1, 1) in ('2', '3', '4', '5') then tel.contato_telefone
            when length(tel.contato_telefone) = 8 and substr(tel.contato_telefone, 1, 1) not in ('6', '7', '8', '9') then concat('9', tel.contato_telefone)
            when length(tel.contato_telefone) = 9 and substr(tel.contato_telefone, 1, 1) = '9' then tel.contato_telefone
        end
    ) as telefone_cadun,
    (select max(rp.data_particao) from {{ ref('raw_identificacao_primeira_pessoa') }} as rp) as data_particao,
    (select max(rp2.data_particao) from {{ ref('raw_identificacao_primeira_pessoa') }} as rp2) as data_base_cadunico
from membros as m
left join rf on m.id_familia = rf.id_familia
left join doc on m.id_membro_familia = doc.id_membro_familia
left join doc as doc_rf on rf.id_membro_familia = doc_rf.id_membro_familia
left join tel on m.id_familia = tel.id_familia
left join en on m.id_familia = en.id_familia
left join utl on en.id_unidade_territorial = utl.utl_codigo
left join utl_norm
    on trim(regexp_replace(normalize(upper(en.unidade_territorial), nfd), r'\pM', '')) = utl_norm.utl_descricao_norm
left join cas_override on m.id_membro_familia = cas_override.id_membro_familia
