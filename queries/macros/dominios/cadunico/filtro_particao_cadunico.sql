{% macro obter_particao_cadunico() %}
    {#- A partição é um argumento de run: --vars "{particao_cadunico: '2026-09-11'}".
        Sem o argumento, usa a última partição da base do CadÚnico. -#}
    {%- set p = var('particao_cadunico', none) -%}
    {%- if p -%}{%- do return(p) -%}{%- endif -%}
    {%- set m = run_query("select max(data_particao) from `rj-smas.protecao_social_cadunico.prefeitura`").columns[0].values()[0] if execute else none -%}
    {%- do return(m) -%}
{% endmacro %}

{% macro filtro_particao_cadunico() %}
    {%- set p = obter_particao_cadunico() -%}
    {%- if p -%}data_particao = date('{{ p }}'){%- endif -%}
{% endmacro %}
