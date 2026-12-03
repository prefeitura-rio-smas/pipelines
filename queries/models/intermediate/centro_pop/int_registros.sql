{{ config(alias='int_registros_centro_pop', schema='core' if target.name == 'prod' else 'gerenciamento__dbt', materialized='table', tags=['planilha_unificada', 'pu_escopos']) }}
-- Uma ocorrência de resposta/presença; não agrega o histórico por usuário.
{{ registros_centro_pop() }}
