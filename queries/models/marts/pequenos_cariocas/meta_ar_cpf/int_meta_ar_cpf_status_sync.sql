{{ config(materialized='view', tags=['meta_ar_cpf']) }}

{% if target.name == 'prod' %}
{% set full_table = source('meta_ar_cpf_full', 'meta_acordo_resultados_cpf') %}
{% else %}
{% set full_table = source('meta_ar_cpf_full', 'pequenos_cariocas_meta_ar_cpf_dev') %}
{% endif %}

with cw as (
    select id_membro_familia, objectid_arcgis
    from {{ source('pequenos_cariocas', 'crosswalk_meta_acordo_resultados_cpf') }}
),
base as (
    select id_membro_familia, data_particao
    from {{ full_table }}
),
latest as (
    select max(data_particao) as data_particao from base
),
estado as (
    select id_membro_familia, data_particao
    from {{ ref('int_meta_ar_cpf_estado') }}
),
latest_estado as (
    select max(data_particao) as data_particao from estado
),
motivo as (
    select id_membro_familia, status, status_inativo_motivo, cpf, protocolo_status
    from {{ source('meta_ar_cpf_aux', 'motivo_inativo_meta_ar_cpf') }}
)
select
    cw.id_membro_familia,
    cw.objectid_arcgis,
    (select max(f.data_particao) from base f where f.id_membro_familia = cw.id_membro_familia) as data_saida,
    m.status as status_programa,
    m.status_inativo_motivo,
    m.cpf as cpf_programa,
    m.protocolo_status as protocolo_status_programa
from cw
left join motivo m using (id_membro_familia)
where not exists (
    select 1 from base f
    where f.id_membro_familia = cw.id_membro_familia
      and f.data_particao = (select data_particao from latest)
)
and not exists (
    select 1 from estado e
    where e.id_membro_familia = cw.id_membro_familia
      and e.data_particao = (select data_particao from latest_estado)
)
