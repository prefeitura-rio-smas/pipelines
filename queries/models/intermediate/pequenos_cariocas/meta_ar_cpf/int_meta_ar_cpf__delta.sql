{{ config(materialized='view', tags=['meta_ar_cpf']) }}

with m as (

    select * from {{ ref('int_meta_ar_cpf__estado') }} as e
    where e.data_particao = (
        select max(e2.data_particao)
        from {{ ref('int_meta_ar_cpf__estado') }} as e2
    )

),

cw as (

    select * from {{ source('pequenos_cariocas', 'crosswalk_meta_acordo_resultados_cpf') }}

),

r as (

    select * from {{ ref('raw_meta_ar_cpf') }}

)

select
    cw.objectid_arcgis as objectid,
    m.id_membro_familia,
    m.id_familia,
    m.nome,
    m.sexo,
    cast(m.idade as string) as idade,
    m.nascimento_data,
    m.subprefeitura,
    m.regiao_administrativa,
    m.grupo,
    m.grupo_detalhado,
    m.status,
    m.status_inativo_motivo,
    m.status_monitoramento_cpf,
    m.cpf_pic,
    m.cpf_cadun,
    m.cas,
    m.protocolo_secretaria,
    m.protocolo_id,
    m.protocolo_descricao,
    m.protocolo_status,
    m.protocolo_data_referencia,
    m.condicao_cadastro_cadun,
    m.data_atualizacao_cadun,
    m.nome_rf_cadun,
    m.cpf_rf_cadun,
    m.telefone_cadun,
    m.bairro_cadun,
    m.unidade_territorial_cadun,
    m.endereco_cadun,
    m.complemento_cadun,
    m.complemento_adicional_cadun,
    m.refencia_logradouro_cadun,
    m.data_particao_cadun,
    m.data_entrada,
    m.data_saida,
    m.data_ingresso,
    r.nome as nome_layer,
    r.sexo as sexo_layer,
    r.idade as idade_layer,
    r.nascimento_data as nascimento_data_layer,
    r.subprefeitura as subprefeitura_layer,
    r.regiao_administrativa as regiao_administrativa_layer,
    r.grupo as grupo_layer,
    r.grupo_detalhado as grupo_detalhado_layer,
    r.status as status_layer,
    r.status_inativo_motivo as status_inativo_motivo_layer,
    r.status_monitoramento_cpf as status_monitoramento_cpf_layer,
    r.cpf_pic as cpf_pic_layer,
    r.cpf_cadun as cpf_cadun_layer,
    r.cas as cas_layer,
    r.protocolo_secretaria as protocolo_secretaria_layer,
    r.protocolo_id as protocolo_id_layer,
    r.protocolo_descricao as protocolo_descricao_layer,
    r.protocolo_status as protocolo_status_layer,
    r.protocolo_data_referencia as protocolo_data_referencia_layer,
    r.condicao_cadastro_cadun as condicao_cadastro_cadun_layer,
    r.data_atualizacao_cadun as data_atualizacao_cadun_layer,
    r.nome_rf_cadun as nome_rf_cadun_layer,
    r.cpf_rf_cadun as cpf_rf_cadun_layer,
    r.telefone_cadun as telefone_cadun_layer,
    r.bairro_cadun as bairro_cadun_layer,
    r.unidade_territorial_cadun as unidade_territorial_cadun_layer,
    r.endereco_cadun as endereco_cadun_layer,
    r.complemento_cadun as complemento_cadun_layer,
    r.complemento_adicional_cadun as complemento_adicional_cadun_layer,
    r.refencia_logradouro_cadun as refencia_logradouro_cadun_layer,
    r.data_particao_cadun as data_particao_cadun_layer,
    r.data_entrada as data_entrada_layer,
    r.data_saida as data_saida_layer,
    r.data_ingresso as data_ingresso_layer,
    (
        m.nome is distinct from r.nome
        or m.sexo is distinct from r.sexo
        or cast(m.idade as string) is distinct from r.idade
        or m.nascimento_data is distinct from r.nascimento_data
        or m.subprefeitura is distinct from r.subprefeitura
        or m.regiao_administrativa is distinct from r.regiao_administrativa
        or m.grupo is distinct from r.grupo
        or m.grupo_detalhado is distinct from r.grupo_detalhado
        or m.status is distinct from r.status
        or m.status_inativo_motivo is distinct from r.status_inativo_motivo
        or m.status_monitoramento_cpf is distinct from r.status_monitoramento_cpf
        or m.cpf_pic is distinct from r.cpf_pic
        or m.cpf_cadun is distinct from r.cpf_cadun
        or m.cas is distinct from r.cas
        or m.protocolo_secretaria is distinct from r.protocolo_secretaria
        or m.protocolo_id is distinct from r.protocolo_id
        or m.protocolo_descricao is distinct from r.protocolo_descricao
        or m.protocolo_status is distinct from r.protocolo_status
        or m.protocolo_data_referencia is distinct from r.protocolo_data_referencia
        or m.condicao_cadastro_cadun is distinct from r.condicao_cadastro_cadun
        or m.data_atualizacao_cadun is distinct from r.data_atualizacao_cadun
        or m.nome_rf_cadun is distinct from r.nome_rf_cadun
        or m.cpf_rf_cadun is distinct from r.cpf_rf_cadun
        or m.telefone_cadun is distinct from r.telefone_cadun
        or m.bairro_cadun is distinct from r.bairro_cadun
        or m.unidade_territorial_cadun is distinct from r.unidade_territorial_cadun
        or m.endereco_cadun is distinct from r.endereco_cadun
        or m.complemento_cadun is distinct from r.complemento_cadun
        or m.complemento_adicional_cadun is distinct from r.complemento_adicional_cadun
        or m.refencia_logradouro_cadun is distinct from r.refencia_logradouro_cadun
        or m.data_particao_cadun is distinct from r.data_particao_cadun
        or m.data_entrada is distinct from r.data_entrada
        or m.data_saida is distinct from r.data_saida
        or m.data_ingresso is distinct from r.data_ingresso
    ) as has_delta
from m
inner join cw on m.id_membro_familia = cw.id_membro_familia
left join r on cw.objectid_arcgis = cast(r.objectid as int64)
