-- Camada Intermediate: Acolhimentos no grao (id_ciclo x data_referencia).
-- Faz a explosao temporal via GENERATE_DATE_ARRAY (cada dia = 1 linha por ciclo)
-- sobre int_acolhimento_ciclos. A fct_acolhimento_diaria (mart) adiciona as
-- surrogate keys e os joins com dim_usuarios (cpf) e dim_unidades (tipo_publico).
-- Filtro: data_entrada >= 1980-01-01 (saneada em int_acolhimento_ciclos) e
--   data_referencia <= current_date('America/Sao_Paulo').

with ciclos as (
    select * from {{ ref('int_acolhimento_ciclos') }}
),

explodido as (
    select
        c.id_ciclo,
        c.id_usuario,
        c.id_unidade,
        c.data_entrada,
        c.data_saida,
        c.data_solicitacao,
        c.data_regulacao,
        c.dias_acolhimento,
        c.flag_em_acolhimento,
        c.indicador_ciclo,
        c.motivo_saida,
        data_referencia
    from ciclos as c
    cross join
        unnest(
            generate_date_array(
                c.data_entrada,
                coalesce(c.data_saida, current_date('America/Sao_Paulo'))
            )
        ) as data_referencia
    where
        c.data_entrada >= date '1980-01-01'
        and data_referencia <= current_date('America/Sao_Paulo')
)

select * from explodido
