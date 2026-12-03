{% macro datas_atendimentos_tecnicos() %}
    select
        e.id_usuario,
        e.id_unidade,
        coalesce(
            (
                select max(safe.parse_date('%d/%m/%Y', data_informada))
                from unnest(regexp_extract_all(
                    {{ texto_html_legivel('e.descricao_evolucao') }},
                    r'(?i)Registro\s*:\s*(\d{2}/\d{2}/\d{4})'
                )) as data_informada
                where safe.parse_date('%d/%m/%Y', data_informada) <= current_date('America/Sao_Paulo')
            ),
            date(e.data_evolucao)
        ) as data_ultimo_atend_tecnico_informada,
        date(e.data_evolucao) as data_evolucao
    from (
        {{ preparar_evolucoes(incluir_nivel_conta=true) }}
    ) as e
    where
        e.tipo_servico = 'centro_pop'
        and e.nivel_conta in (2, 5)
{% endmacro %}
