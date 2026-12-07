{% macro normalizar_texto_centro_pop(expr) %}
    case when lower(trim({{ expr }})) in ('', '-', 'undefined', 'null', 'não informado', 'nao informado', 'não informada', 'nao informada') then null else trim({{ expr }}) end
{% endmacro %}

{% macro interpretar_data_centro_pop(expr) %}
    coalesce(
        safe.parse_date('%d/%m/%Y', regexp_extract(trim({{ expr }}), r'^\d{2}/\d{2}/\d{4}')),
        safe_cast(regexp_extract(trim({{ expr }}), r'^\d{4}-\d{2}-\d{2}') as date)
    )
{% endmacro %}

{% macro valores_campos_centro_pop(campos, labels, modo='texto', normalizar_rotulo=false) %}
    array(
        select distinct valor from (
            select
                {% if modo == 'flag' %}
                    case lower(trim(c.valor)) when 's' then 'Sim' when 'sim' then 'Sim' when 'n' then 'Não' when 'não' then 'Não' when 'nao' then 'Não' end
                {% elif modo == 'data' %}
                    cast({{ interpretar_data_centro_pop('c.valor') }} as string)
                {% else %}
{{ normalizar_texto_centro_pop('c.valor') }}
{% endif %} as valor
            from unnest({{ campos }}) as c
            where
                {% if normalizar_rotulo %}
                    regexp_replace(lower(trim(c.label)), r'[\p{P}\s]+$', '')
                {% else %}
                    regexp_replace(trim(c.label), r':\s*$', '')
                {% endif %} in (
                {% for label in labels %}'{{ label | lower if normalizar_rotulo else label }}'{% if not loop.last %}, {% endif %}{% endfor %}
            )
        ) where valor is not null order by valor
    )
{% endmacro %}

{% macro tipos_campos_centro_pop() %}
    {{ return({
        'data_inclusao_pai': 'DATE', 'data_inclusao_informada': 'STRING',
        'motivo_principal_permanencia_rua': 'STRING', 'motivo_secundario_permanencia_rua': 'STRING',
        'possui_referencias_familiares': 'STRING', 'territorio_referencia_familia': 'STRING',
        'possibilidade_reinsercao_familiar': 'STRING', 'uso_substancias_psicoativas': 'STRING',
        'situacao_saude': 'STRING', 'local_tratamento': 'STRING',
        'possui_problema_saude': 'STRING', 'realiza_acompanhamento_saude': 'STRING',
        'data_desligamento': 'DATE', 'data_desligamento_informada': 'STRING',
        'motivo_desligamento': 'STRING', 'motivo_desligamento_outros': 'STRING',
        'demandas': 'ARRAY<STRING>', 'encaminhamentos': 'ARRAY<STRUCT<label STRING, valor STRING>>',
        'observacoes': 'STRING', 'empregabilidade_imediata': 'STRING', 'capacidade_habilidades': 'STRING',
        'interesse_curso': 'STRING', 'resultado_acesso': 'STRING', 'resultado_descricao': 'STRING',
        'id_atividade': 'INT64', 'nome_atividade': 'STRING', 'data_presenca': 'DATE', 'hora_presenca': 'STRING'
    }) }}
{% endmacro %}

{% macro registros_centro_pop() %}
{% set titulo_atendimento_social = 'Centro POP - Atendimento Social' %}
with formularios as (
    select p.id_usuario, f.*, posicao
    from ({{ agrupar_formularios(ref('int_formularios')) }}) p, unnest(p.formularios) f with offset posicao
),
presencas as (
    select distinct p.id_usuario, p.id_unidade, p.id_atividade,
        safe_cast(p.data_presenca as date) data_presenca,
        {{ normalizar_hora_atendimento('cast(p.hora_presenca as string)') }} hora_presenca, a.nome_atividade
    from {{ ref('fct_presencas_usuarios') }} p
    join {{ ref('dim_unidades') }} u on p.id_unidade = u.id_unidade and u.tipo_unidade = 'Centro POP'
    join {{ ref('dim_usuarios') }} c on p.id_usuario = c.id_usuario
    left join {{ ref('raw_atividades_grupo') }} a on p.id_atividade = a.id_atividade
),
publico as (
    select p.id_usuario from (
    {{ agrupar_atendimentos() }}
) p, unnest(p.atendimentos) a where a.tipo_servico = 'centro_pop'
    union distinct select id_usuario from formularios where titulo_formulario in ('Centro POP - Plano de Atendimento Individual (PAI)', 'Centro POP - Atendimento Social', 'Centro POP - Desligamento PAI')
    union distinct select id_usuario from presencas
),
valores as (
    select f.*,
        {{ valores_campos_centro_pop('f.campos', ['Data do atendimento'], 'data') }} inclusoes,
        {{ valores_campos_centro_pop('f.campos', ['Data do atendimento']) }} inclusoes_originais,
        {{ valores_campos_centro_pop('f.campos', ['Motivo secundário da ida às ruas']) }} motivos_rua,
        {{ valores_campos_centro_pop('f.campos', ['Possui referências familiares?'], 'flag') }} referencias,
        {{ valores_campos_centro_pop('f.campos', ['Território da referência familiar']) }} territorios,
        {{ valores_campos_centro_pop('f.campos', ['Existe possibilidade de reinserção familiar?'], 'flag') }} reinsercoes,
        {{ valores_campos_centro_pop('f.campos', ['Está pronto para empregabilidade imediata'], 'flag', normalizar_rotulo=true) }} empregabilidades,
        {{ valores_campos_centro_pop('f.campos', ['Descrição das capacidades/habilidades'], normalizar_rotulo=true) }} habilidades,
        {{ valores_campos_centro_pop('f.campos', ['Tem interesse em fazer curso'], 'flag', normalizar_rotulo=true) }} interesses_curso,
        {{ valores_campos_centro_pop('f.campos', ['Faz uso de substâncias psicoativas?'], 'flag') }} substancias,
        {{ valores_campos_centro_pop('f.campos', ['Situação']) }} situacoes,
        {{ valores_campos_centro_pop('f.campos', ['Local onde faz tratamento']) }} tratamentos,
        {{ valores_campos_centro_pop('f.campos', ['Data do desligamento'], 'data') }} desligamentos,
        {{ valores_campos_centro_pop('f.campos', ['Data do desligamento']) }} desligamentos_originais,
        {{ valores_campos_centro_pop('f.campos', ['Motivo do desligamento']) }} motivos_desligamento,
        {{ valores_campos_centro_pop('f.campos', ['Outros']) }} outros_desligamento,
        {{ valores_campos_centro_pop('f.campos', ['Demanda inicial', 'Identificação das demandas apresentadas pelo usuário']) }} demandas_extraidas,
        array(select distinct as struct regexp_replace(trim(c.label), r':\s*$', '') label, {{ normalizar_texto_centro_pop('c.valor') }} valor
            from unnest(f.campos) c where starts_with(trim(c.label), 'Encaminhamentos') and {{ normalizar_texto_centro_pop('c.valor') }} is not null order by label, valor) encaminhamentos_extraidos
    from formularios f join publico p on f.id_usuario = p.id_usuario
    join {{ ref('dim_usuarios') }} u on f.id_usuario = u.id_usuario
    where f.data_cancelamento is null and f.titulo_formulario in (
        'Centro POP - Plano de Atendimento Individual (PAI)', 'Centro POP - Atendimento Social', 'Centro POP - Desligamento PAI', 'Situação de Saúde'
    )
),
html as (
    select v.id_usuario, v.id_unidade, 'formulario_html' origem,
        case v.titulo_formulario when 'Situação de Saúde' then 'saude' when 'Centro POP - Plano de Atendimento Individual (PAI)' then 'pai' when 'Centro POP - Desligamento PAI' then 'desligamento' else 'atendimento_social' end tipo_registro,
        if(v.titulo_formulario = 'Situação de Saúde', 'pessoa', 'unidade') abrangencia,
        v.id_evolucao_modulo, v.titulo_formulario,
        v.data_ocorrencia, v.origem_data_ocorrencia, v.situacao_data_ocorrencia,
        cast(v.data_evolucao as datetime) data_registro, cast(v.data_evolucao as datetime) data_resposta,
        to_json_string(struct(v.id_evolucao_modulo, v.id_unidade, v.titulo_formulario, v.observacoes_html as observacoes, v.campos)) chave_origem,
        {% set valores_html = {
            'data_inclusao_pai': "if(v.titulo_formulario = 'Centro POP - Plano de Atendimento Individual (PAI)', safe_cast(if(array_length(v.inclusoes) = 1, v.inclusoes[safe_offset(0)], null) as date), null)",
            'data_inclusao_informada': "if(v.titulo_formulario = 'Centro POP - Plano de Atendimento Individual (PAI)', array_to_string(v.inclusoes_originais, ' | '), null)",
            'motivo_secundario_permanencia_rua': 'if(array_length(v.motivos_rua) = 1, v.motivos_rua[safe_offset(0)], null)',
            'possui_referencias_familiares': 'if(array_length(v.referencias) = 1, v.referencias[safe_offset(0)], null)', 'territorio_referencia_familia': 'if(array_length(v.territorios) = 1, v.territorios[safe_offset(0)], null)',
            'possibilidade_reinsercao_familiar': 'if(array_length(v.reinsercoes) = 1, v.reinsercoes[safe_offset(0)], null)', 'uso_substancias_psicoativas': 'if(array_length(v.substancias) = 1, v.substancias[safe_offset(0)], null)',
            'empregabilidade_imediata': 'if(array_length(v.empregabilidades) = 1, v.empregabilidades[safe_offset(0)], null)',
            'capacidade_habilidades': 'if(array_length(v.habilidades) = 1, v.habilidades[safe_offset(0)], null)',
            'interesse_curso': 'if(array_length(v.interesses_curso) = 1, v.interesses_curso[safe_offset(0)], null)',
            'situacao_saude': "nullif(array_to_string(v.situacoes, ' | '), '')", 'local_tratamento': "nullif(array_to_string(v.tratamentos, ' | '), '')",
            'data_desligamento': 'safe_cast(if(array_length(v.desligamentos) = 1, v.desligamentos[safe_offset(0)], null) as date)', 'data_desligamento_informada': "array_to_string(v.desligamentos_originais, ' | ')",
            'motivo_desligamento': 'if(array_length(v.motivos_desligamento) = 1, v.motivos_desligamento[safe_offset(0)], null)', 'motivo_desligamento_outros': 'if(array_length(v.outros_desligamento) = 1, v.outros_desligamento[safe_offset(0)], null)',
            'demandas': 'v.demandas_extraidas', 'encaminhamentos': 'v.encaminhamentos_extraidos'
        } %}
        {% set grupos_html = {
            'data_inclusao_pai': 'Centro POP - Plano de Atendimento Individual (PAI)', 'data_inclusao_informada': 'Centro POP - Plano de Atendimento Individual (PAI)',
            'motivo_secundario_permanencia_rua': 'Centro POP - Atendimento Social', 'possui_referencias_familiares': 'Centro POP - Atendimento Social',
            'territorio_referencia_familia': 'Centro POP - Atendimento Social', 'possibilidade_reinsercao_familiar': 'Centro POP - Atendimento Social',
            'empregabilidade_imediata': titulo_atendimento_social, 'capacidade_habilidades': titulo_atendimento_social,
            'interesse_curso': titulo_atendimento_social,
            'uso_substancias_psicoativas': 'Situação de Saúde', 'situacao_saude': 'Situação de Saúde', 'local_tratamento': 'Situação de Saúde',
            'data_desligamento': 'Centro POP - Desligamento PAI', 'data_desligamento_informada': 'Centro POP - Desligamento PAI',
            'motivo_desligamento': 'Centro POP - Desligamento PAI', 'motivo_desligamento_outros': 'Centro POP - Desligamento PAI'
        } %}
{% for campo, tipo in tipos_campos_centro_pop().items() %}
{% if campo == 'possui_problema_saude' or campo == 'realiza_acompanhamento_saude' %}
                {% set respostas = 'v.situacoes' if campo == 'possui_problema_saude' else 'v.tratamentos' %}
                if(v.titulo_formulario = 'Situação de Saúde', case (select logical_or({{ interpretar_resposta_saude('resposta') }}) from unnest({{ respostas }}) resposta) when true then 'Sim' when false then 'Não' end, cast(null as {{ tipo }}))
            {% elif campo == 'observacoes' %}
                {{ normalizar_texto_centro_pop('v.observacoes') }}
            {% elif campo in valores_html %}
{% if campo in grupos_html %}if(v.titulo_formulario = '{{ grupos_html[campo] }}', {{ valores_html[campo] }}, cast(null as {{ tipo }})){% else %}{{ valores_html[campo] }}{% endif %}
            {% else %}cast(null as {{ tipo }}){% endif %} as {{ campo }},
        {% endfor %}
        (select countif(tamanho > 1) from unnest([
            if(v.titulo_formulario = 'Centro POP - Plano de Atendimento Individual (PAI)', array_length(v.inclusoes), 0),
            if(v.titulo_formulario = 'Centro POP - Atendimento Social', array_length(v.motivos_rua), 0),
            if(v.titulo_formulario = 'Centro POP - Atendimento Social', array_length(v.referencias), 0),
            if(v.titulo_formulario = 'Centro POP - Atendimento Social', array_length(v.territorios), 0),
            if(v.titulo_formulario = 'Centro POP - Atendimento Social', array_length(v.reinsercoes), 0),
            if(v.titulo_formulario = '{{ titulo_atendimento_social }}', array_length(v.empregabilidades), 0),
            if(v.titulo_formulario = '{{ titulo_atendimento_social }}', array_length(v.habilidades), 0),
            if(v.titulo_formulario = '{{ titulo_atendimento_social }}', array_length(v.interesses_curso), 0),
            if(v.titulo_formulario = 'Situação de Saúde', array_length(v.substancias), 0),
            if(v.titulo_formulario = 'Centro POP - Desligamento PAI', array_length(v.desligamentos), 0),
            if(v.titulo_formulario = 'Centro POP - Desligamento PAI', array_length(v.motivos_desligamento), 0),
            if(v.titulo_formulario = 'Centro POP - Desligamento PAI', array_length(v.outros_desligamento), 0)
        ]) tamanho) conflitos
    from valores v
),
questionarios as (
    select distinct q.id_prontuario id_usuario, cast(null as int64) id_unidade, 'questionario_estruturado' origem,
        'situacao_rua' tipo_registro, 'pessoa' abrangencia, cast(null as string) id_evolucao_modulo,
        'Situação do usuário / motivo da ida às ruas' titulo_formulario,
        cast(q.data_evolucao as date) data_ocorrencia, 'fonte' origem_data_ocorrencia, 'nao_mapeado' situacao_data_ocorrencia,
        cast(q.data_evolucao as datetime) data_registro, cast(r.data_resposta as datetime) data_resposta,
        to_json_string(struct(q.id_modulo, q.id_template, q.id_evolucao, r.id_questao, r.data_resposta, r.resposta)) chave_origem,
        {% for campo, tipo in tipos_campos_centro_pop().items() %}
{% if campo == 'motivo_principal_permanencia_rua' %}{{ normalizar_texto_centro_pop('r.resposta') }}{% else %}cast(null as {{ tipo }}){% endif %} as {{ campo }},
        {% endfor %}
        0 conflitos
    from {{ ref('raw_evolucoes_questionario') }} q
    join {{ ref('raw_evolucoes_questionario_lista') }} r on q.id_evolucao = r.id_evolucao and q.id_template = r.id_template and q.id_modulo is not distinct from r.id_modulo
    join publico p on q.id_prontuario = p.id_usuario
    join {{ ref('dim_usuarios') }} u on q.id_prontuario = u.id_usuario
    where q.id_template = 3 and r.id_questao = 18 and {{ normalizar_texto_centro_pop('r.resposta') }} is not null
),
atividades as (
    select p.id_usuario, p.id_unidade, 'presenca' origem, 'participacao' tipo_registro, 'unidade' abrangencia,
        cast(null as string) id_evolucao_modulo, 'Presença em atividade coletiva' titulo_formulario,
        cast(p.data_presenca as date) data_ocorrencia, 'fonte' origem_data_ocorrencia, 'nao_mapeado' situacao_data_ocorrencia,
        cast(p.data_presenca as datetime) data_registro, cast(p.data_presenca as datetime) data_resposta,
        to_json_string(struct(p.id_atividade, p.data_presenca, p.hora_presenca, p.id_unidade)) chave_origem,
        {% for campo, tipo in tipos_campos_centro_pop().items() %}
{% if campo in ['id_atividade', 'nome_atividade', 'data_presenca', 'hora_presenca'] %}p.{{ campo }}{% else %}cast(null as {{ tipo }}){% endif %} as {{ campo }},
        {% endfor %}
        0 conflitos
    from presencas p
),
registros as (
    select * from html union all select * from questionarios union all select * from atividades
)
select distinct to_hex(sha256(to_json_string(struct(r.id_usuario, r.origem, r.chave_origem)))) id_registro,
    r.* except(chave_origem), u.nome_unidade
from registros r left join {{ ref('dim_unidades') }} u on r.id_unidade = u.id_unidade
{% endmacro %}



{% macro assuntos_perfil_centro_pop() %}
    {{ return({
        'pai': ['data_inclusao_pai', 'data_inclusao_informada', 'demandas', 'encaminhamentos', 'observacoes'],
        'atendimento_social': ['motivo_secundario_permanencia_rua', 'possui_referencias_familiares', 'territorio_referencia_familia', 'possibilidade_reinsercao_familiar', 'demandas', 'encaminhamentos', 'observacoes'],
        'saude': ['uso_substancias_psicoativas', 'situacao_saude', 'local_tratamento', 'possui_problema_saude', 'realiza_acompanhamento_saude', 'observacoes'],
        'situacao_rua': ['motivo_principal_permanencia_rua'],
        'desligamento': ['data_desligamento', 'data_desligamento_informada', 'motivo_desligamento', 'motivo_desligamento_outros', 'observacoes']
    }) }}
{% endmacro %}

{% macro nome_campo_perfil_centro_pop(assunto, campo) -%}
{{ 'data_inclusao_pai_informada' if campo == 'data_inclusao_informada' else (campo ~ '_' ~ assunto if campo in ['demandas', 'encaminhamentos', 'observacoes'] else campo) }}
{%- endmacro %}

{% macro perfil_publico_centro_pop(alias, listas_em_texto=false, indicadores_medicos=none) %}
{% if listas_em_texto %}array_to_string(coalesce({{ alias }}.unidades_atendimento, []), ', '){% else %}coalesce({{ alias }}.unidades_atendimento, []){% endif %} as unidades_atendimento,
    coalesce({{ alias }}.possui_registro_pai, '') as possui_registro_pai
    {% for assunto, campos in assuntos_perfil_centro_pop().items() %}
{% if assunto == 'desligamento' %}
, safe_cast({{ alias }}.data_ocorrencia_desligamento as DATE) as data_ocorrencia_desligamento_pai
, coalesce({{ alias }}.origem_data_ocorrencia_desligamento, '') as origem_data_ocorrencia_desligamento_pai
, coalesce({{ alias }}.situacao_data_ocorrencia_desligamento, '') as situacao_data_ocorrencia_desligamento_pai
, safe_cast({{ alias }}.data_registro_desligamento as DATETIME) as data_hora_registro_desligamento_pai
, safe_cast({{ alias }}.data_resposta_desligamento as DATETIME) as data_hora_resposta_desligamento_pai
, safe_cast({{ alias }}.data_desligamento as DATE) as data_desligamento_pai
, coalesce({{ alias }}.data_desligamento_informada, '') as data_desligamento_pai_informada
, coalesce({{ alias }}.motivo_desligamento, '') as motivo_desligamento_pai
, coalesce({{ alias }}.motivo_desligamento_outros, '') as complemento_motivo_desligamento_pai
, coalesce({{ alias }}.observacoes_desligamento, '') as observacoes_desligamento_pai
{% else %}
        , coalesce(cast({{ alias }}.data_ocorrencia_{{ assunto }} as string), '') as data_ocorrencia_{{ assunto }}
        , coalesce({{ alias }}.origem_data_ocorrencia_{{ assunto }}, '') as origem_data_ocorrencia_{{ assunto }}, coalesce({{ alias }}.situacao_data_ocorrencia_{{ assunto }}, '') as situacao_data_ocorrencia_{{ assunto }}
        , coalesce(cast({{ alias }}.data_registro_{{ assunto }} as string), '') as data_registro_{{ assunto }}
        , coalesce(cast({{ alias }}.data_resposta_{{ assunto }} as string), '') as data_resposta_{{ assunto }}
{% for campo in campos %}
{% set nome = nome_campo_perfil_centro_pop(assunto, campo) %}
            , {% if campo in ['demandas', 'encaminhamentos'] %}{% if listas_em_texto %}array_to_string(coalesce({{ alias }}.{{ nome }}, []), ', '){% else %}coalesce({{ alias }}.{{ nome }}, []){% endif %}
              {% elif indicadores_medicos is not none and nome in indicadores_medicos %}{{ indicadores_medicos[nome] }}
              {% else %}coalesce(cast({{ alias }}.{{ nome }} as string), ''){% endif %} as {{ nome }}
{% endfor %}
{% endif %}
{% endfor %}
    , coalesce({{ alias }}.empregabilidade_imediata, 'Não Informado') as flag_empregabilidade_imediata
    , coalesce({{ alias }}.capacidade_habilidades, 'Não Informado') as capacidade_habilidades
    , coalesce({{ alias }}.interesse_curso, 'Não Informado') as flag_interesse_curso
    , if(nullif(trim(cast({{ alias }}.data_inclusao_pai as string)), '') is not null, 'Sim', 'Não') as flag_incluido_acompanhamento_pai
{% endmacro %}
