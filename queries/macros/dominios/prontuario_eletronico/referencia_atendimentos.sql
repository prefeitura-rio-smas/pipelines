-- noqa: disable=LT02
{% macro prontuario_data_atendimentos() -%}
    {%- set referencia = var('prontuario_data_referencia', none) -%}
    {%- set gerar_programada = var('prontuario_gerar_programada', false) -%}
    {%- if gerar_programada -%}
        {%- if referencia is not none or target.name != 'staging' or flags.WHICH != 'compile' -%}
            {{ exceptions.raise_compiler_error('Gere a programada com dbt compile no target staging e sem prontuario_data_referencia.') }}
        {%- endif -%}
        date(@run_time, 'America/Sao_Paulo')
    {%- elif referencia is not none -%}
        {%- if target.name != 'ci' or not modules.re.fullmatch('prontuario_[a-z0-9_]+', var('schema_id', '')) -%}
            {{ exceptions.raise_compiler_error('Use prontuario_data_referencia no target ci com schema_id iniciado por prontuario_.') }}
        {%- endif -%}
        {%- if not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', referencia | string) -%}
            {{ exceptions.raise_compiler_error('Use prontuario_data_referencia no formato AAAA-MM-DD.') }}
        {%- endif -%}
        date '{{ referencia }}'
    {%- else -%}
        current_date()
    {%- endif -%}
{%- endmacro %}

{% macro prontuario_fonte_atendimentos(relacao) -%}
    {%- set data = prontuario_data_atendimentos() -%}
    {{- relacao -}}
    {%- if data != 'current_date()' %} for system_time as of timestamp(datetime({{ data }}, time '05:00:00'), 'America/Sao_Paulo'){% endif -%}
{%- endmacro %}
