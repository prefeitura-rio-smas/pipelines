{{ config(materialized='ephemeral', tags=['meta_ar_cpf']) }}

select * except (is_sem_cpf)
from {{ ref('int_meta_ar_cpf__composicao') }}
where is_sem_cpf
