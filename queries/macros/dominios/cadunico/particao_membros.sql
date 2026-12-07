{% macro obter_particao_membros() %}
    {#- A foto de membros é um argumento de run: --vars "{particao_membros: '2026-09-11'}".
        Sem o argumento, usa a última partição <= data_corte_membros. -#}
    {%- set p = var('particao_membros', none) -%}
    {%- if p -%}{%- do return(p) -%}{%- endif -%}
    {%- set corte = var('data_corte_membros', '2026-09-30') -%}
    {%- set q -%}
        select max(data_particao)
        from `rj-smas.protecao_social_cadunico.identificacao_primeira_pessoa`
        where data_particao <= date('{{ corte }}')
    {%- endset -%}
    {%- set m = run_query(q).columns[0].values()[0] if execute else none -%}
    {%- do return(m) -%}
{% endmacro %}
