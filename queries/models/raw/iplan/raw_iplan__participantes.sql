{{ config(materialized='view', tags=['meta_ar_cpf']) }}

select
    id_familia,
    id_membro_familia,
    pic
from {{ source('iplan', 'participantes') }}
