{{ config(materialized='view', tags=['meta_ar_cpf']) }}

select * from {{ ref('int_meta_ar_cpf__estado') }}
