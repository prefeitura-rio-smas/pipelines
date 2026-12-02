{% macro agrupar_formularios(relation) %}
select
    id_usuario,
    array_agg(
        (select as struct f.* except (id_usuario))
        order by data_evolucao, id_evolucao_modulo, titulo_formulario, observacoes_html, id_unidade, id_profissional, data_cancelamento
    ) as formularios
from {{ relation }} as f
group by id_usuario
{% endmacro %}
