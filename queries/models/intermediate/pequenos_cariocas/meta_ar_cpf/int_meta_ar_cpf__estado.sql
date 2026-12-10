{{ config(
    materialized='incremental',
    unique_key='id_membro_familia',
    partition_by={'field': 'data_particao', 'data_type': 'date'},
    incremental_strategy='insert_overwrite',
    tags=['meta_ar_cpf']
) }}

with cw as (

    select
        id_membro_familia,
        objectid_arcgis
    from {{ source('pequenos_cariocas', 'crosswalk_meta_acordo_resultados_cpf') }}

),

comp as (

    select c.*
    from {{ ref('int_meta_ar_cpf__composicao') }} as c
    inner join cw on c.id_membro_familia = cw.id_membro_familia
    where c.data_particao = (
        select max(c2.data_particao)
        from {{ ref('int_meta_ar_cpf__composicao') }} as c2
    )

),

layer as (

    select *
    from {{ ref('raw_meta_ar_cpf') }}

),

{% if is_incremental() %}
    hist as (

        select
            id_membro_familia,
            min(data_entrada) as data_entrada,
            max(case when status_monitoramento_cpf = 'ativo' then data_particao end) as ultima_particao_ativa
        from {{ this }}
        group by id_membro_familia

    ),
{% endif %}

final as (

    select
        comp.* except (data_base_cadunico, data_referencia_participante, situacao, data_ingresso, is_sem_cpf)
        replace (
            coalesce(
                nullif(trim(comp.cas), ''),
                nullif(trim(layer.cas), ''),
                'Não Informado'
            ) as cas
        ),
        case when comp.is_sem_cpf then 'ativo' else 'inativo' end as status_monitoramento_cpf,
        coalesce(
            {% if is_incremental() %}hist.data_entrada,{% endif %}
            layer.data_entrada,
            comp.data_particao
        ) as data_entrada,
        case
            when comp.is_sem_cpf then null
            else coalesce(
                {% if is_incremental() %}hist.ultima_particao_ativa,{% endif %}
                layer.data_saida,
                comp.data_particao
            )
        end as data_saida,
        comp.data_ingresso
    from comp
    left join layer on comp.id_membro_familia = layer.id_membro_familia
    {% if is_incremental() %}
        left join hist on comp.id_membro_familia = hist.id_membro_familia
    {% endif %}

),

faltantes as (

    select
        cw.id_membro_familia,
        layer.id_familia,
        if(ip.id_membro_familia is null, layer.cpf_pic, ip.cpf_pic) as cpf_pic,
        layer.cpf_cadun,
        layer.nome,
        layer.sexo,
        layer.nascimento_data,
        safe_cast(layer.idade as int64) as idade,
        layer.subprefeitura,
        layer.regiao_administrativa,
        cast(null as string) as bairro,
        layer.grupo,
        layer.grupo_detalhado,
        if(ip.id_membro_familia is null, layer.status, ip.status) as status,
        if(
            ip.id_membro_familia is null,
            layer.status_inativo_motivo,
            ip.status_inativo_motivo
        ) as status_inativo_motivo,
        layer.cas,
        if(
            ip.id_membro_familia is null,
            layer.protocolo_secretaria,
            ip.protocolo_secretaria
        ) as protocolo_secretaria,
        if(ip.id_membro_familia is null, layer.protocolo_id, ip.protocolo_id) as protocolo_id,
        if(
            ip.id_membro_familia is null,
            layer.protocolo_descricao,
            ip.protocolo_descricao
        ) as protocolo_descricao,
        if(
            ip.id_membro_familia is null,
            layer.protocolo_status,
            ip.protocolo_status
        ) as protocolo_status,
        if(
            ip.id_membro_familia is null,
            layer.protocolo_data_referencia,
            ip.protocolo_data_referencia
        ) as protocolo_data_referencia,
        layer.condicao_cadastro_cadun,
        layer.data_atualizacao_cadun,
        layer.nome_rf_cadun,
        layer.cpf_rf_cadun,
        layer.telefone_cadun,
        layer.bairro_cadun,
        layer.unidade_territorial_cadun,
        layer.endereco_cadun,
        layer.complemento_cadun,
        layer.complemento_adicional_cadun,
        layer.refencia_logradouro_cadun,
        layer.data_particao_cadun,
        (select max(c3.data_particao) from {{ ref('int_meta_ar_cpf__composicao') }} as c3) as data_particao,
        layer.status_monitoramento_cpf,
        layer.data_entrada,
        layer.data_saida,
        layer.data_ingresso
    from cw
    left join comp on cw.id_membro_familia = comp.id_membro_familia
    inner join layer on cw.id_membro_familia = layer.id_membro_familia
    left join {{ ref('int_meta_ar_cpf__iplan') }} as ip
        on cw.id_membro_familia = ip.id_membro_familia
    where comp.id_membro_familia is null

)

select * from final
union all
select * from faltantes
