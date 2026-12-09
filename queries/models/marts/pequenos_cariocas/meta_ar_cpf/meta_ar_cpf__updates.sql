{{ config(materialized='view', tags=['meta_ar_cpf']) }}

select
    objectid,
    cpf_pic,
    cpf_cadun,
    id_familia,
    id_membro_familia,
    nome,
    sexo,
    nascimento_data,
    cast(idade as string) as idade,
    subprefeitura,
    regiao_administrativa,
    grupo,
    grupo_detalhado,
    status,
    cas,
    protocolo_secretaria,
    protocolo_id,
    protocolo_descricao,
    protocolo_status,
    protocolo_data_referencia,
    condicao_cadastro_cadun,
    data_atualizacao_cadun,
    nome_rf_cadun,
    cpf_rf_cadun,
    telefone_cadun,
    bairro_cadun,
    unidade_territorial_cadun,
    endereco_cadun,
    complemento_cadun,
    complemento_adicional_cadun,
    refencia_logradouro_cadun,
    data_particao_cadun,
    status_inativo_motivo,
    data_entrada,
    data_saida,
    data_ingresso,
    status_monitoramento_cpf,
    case
        when status_monitoramento_cpf = 'inativo' then 'status'
        else 'dados'
    end as tipo
from {{ ref('int_meta_ar_cpf__delta') }}
where has_delta
