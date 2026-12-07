{{ config(materialized='view', tags=['meta_ar_cpf']) }}

with m as (

    select * from {{ ref('mart_meta_ar_cpf') }}
    where data_particao = (
        select max(data_particao)
        from {{ ref('mart_meta_ar_cpf') }}
    )
      and status_monitoramento_cpf = 'ativo'
      and data_saida is null

),

cw as (

    select id_membro_familia
    from {{ source('pequenos_cariocas', 'crosswalk_meta_acordo_resultados_cpf') }}

)

select m.*
from m
left join cw using (id_membro_familia)
where cw.id_membro_familia is null
