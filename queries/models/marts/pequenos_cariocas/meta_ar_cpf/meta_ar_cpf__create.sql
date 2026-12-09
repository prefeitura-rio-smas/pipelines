{{ config(materialized='view', tags=['meta_ar_cpf']) }}

with m as (

    select * from {{ ref('mart_meta_ar_cpf') }} as mm
    where mm.data_particao = (
        select max(mm2.data_particao)
        from {{ ref('mart_meta_ar_cpf') }} as mm2
    )
    and mm.status_monitoramento_cpf = 'ativo'
    and mm.data_saida is null

),

cw as (

    select id_membro_familia
    from {{ source('pequenos_cariocas', 'crosswalk_meta_acordo_resultados_cpf') }}

)

select m.*
from m
left join cw on m.id_membro_familia = cw.id_membro_familia
where cw.id_membro_familia is null
