{%- macro drop_pr_staging_schemas(PR_number) %}
{% set pr_str = (PR_number | string | trim) %}
{% if not pr_str %}
{{ exceptions.raise_compiler_error('drop_pr_staging_schemas: PR_number não pode ser vazio.') }}
{% endif %}

{% set prefix = 'ci_' ~ pr_str ~ '__' %}
{% set schemas = adapter.list_schemas(target.database) %}
{% set schemas_to_drop = [] %}

{% for schema_name in schemas %}
{% if schema_name.startswith(prefix) %}
{% do schemas_to_drop.append(schema_name) %}
{% endif %}
{% endfor %}

{% if schemas_to_drop %}
{% for schema_name in schemas_to_drop %}
{% do log('Dropping schema ' ~ target.database ~ '.' ~ schema_name, info=True) %}
{% set relation = api.Relation.create(database=target.database, schema=schema_name) %}
{% do adapter.drop_schema(relation) %}
{% endfor %}
{% else %}
{% do log('No schemas to drop for prefix ' ~ prefix, info=True) %}
{% endif %}
{%- endmacro -%}
