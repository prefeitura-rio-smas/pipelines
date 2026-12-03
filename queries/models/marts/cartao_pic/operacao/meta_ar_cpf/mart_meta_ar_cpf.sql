{{ config(
    materialized='table',
    schema='pic_meta_ar_cpf_test',
    tags=['meta_ar_cpf_test']
) }}

-- Smoke test isolado: copia a foto atual para o dataset de teste,
-- mantendo o mesmo schema do meta_acordo_resultados_cpf.
select *
from `rj-smas.pequenos_cariocas.meta_acordo_resultados_cpf`
where data_particao = date '2026-11-13'
