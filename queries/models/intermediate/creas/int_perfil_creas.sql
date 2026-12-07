{{ config(tags=['planilha_unificada', 'pu_dimensoes']) }}

{#
    Catálogo dos formulários CREAS (escopo da planilha de Média Complexidade).
    Cada assunto define:
      - titulo: título exato do formulário no AcolheRio (int_formularios)
      - campos: pares (rótulo no formulário HTML, nome da coluna no perfil)
#}
{% set formularios_creas = {
    'mse': {
        'titulo': 'CREAS - MSE - Medidas Socioeducativas',
        'campos': [
            ('Data de inclusão no MSE', 'mse_data_inclusao'),
            ('Medida aplicada', 'mse_medida_aplicada'),
            ('Em caso de cumprimento de MSE, qual o status?', 'mse_status'),
            ('Tipo de ato infracional', 'mse_tipo_ato_infracional'),
            ('Adolescente em reinfração?', 'mse_adolescente_em_reinfracao'),
        ],
    },
    'mse_retorno': {
        'titulo': 'CREAS - MSE - RETORNO',
        'campos': [
            ('Data do desligamento', 'mse_data_desligamento'),
            ('Motivo do desligamento', 'mse_motivo_desligamento'),
        ],
    },
    'peti': {
        'titulo': 'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil',
        'campos': [
            ('Data da inclusão no PETI', 'peti_data_inclusao'),
        ],
    },
    'peti_desligamento': {
        'titulo': 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil',
        'campos': [
            ('Data do desligamento do PETI', 'peti_data_desligamento'),
        ],
    },
    'paefi_retorno': {
        'titulo': 'CREAS - PAEFI - RETORNO - Plano de Acompanhamento Familiar',
        'campos': [
            ('Motivos do Desligamento', 'paefi_motivo_desligamento'),
        ],
    },
    'penas_alternativas': {
        'titulo': 'CREAS - Penas e Medidas Alternativas',
        'campos': [
            ('Data de início da prestação de serviços', 'penas_alternativas_data_inicio'),
            ('Data do desligamento', 'penas_alternativas_data_desligamento'),
        ],
    },
} %}

with
-- 1. Entradas do domínio CREAS (formulários e serviço PAEFI)
formularios_por_usuario as (
    select
        p.id_usuario,
        array_agg(f order by f.data_evolucao, f.id_evolucao_modulo) as historico
    from ({{ agrupar_formularios(ref('int_formularios')) }}) as p
    inner join {{ ref('dim_usuarios') }} as u on p.id_usuario = u.id_usuario
    cross join unnest(p.formularios) as f
    where
        f.titulo_formulario in (
            {% for spec in formularios_creas.values() %}
                '{{ spec.titulo }}'{% if not loop.last %},{% endif %}
            {% endfor %}
        )
    group by p.id_usuario
),

paefi_por_unidade as (
    select
        m.id_usuario,
        h.id_unidade,
        safe_cast(h.data_cadastro as date) as paefi_data_inclusao,
        safe_cast(h.data_cancelamento as date) as paefi_data_desligamento
    from {{ ref('int_familias') }} as f
    cross join unnest(f.membros) as m
    inner join {{ ref('dim_usuarios') }} as u on m.id_usuario = u.id_usuario
    inner join {{ ref('int_servicos_agregados') }} as s on f.id_familia = s.id_familia
    cross join unnest(s.servicos_historico) as h
    where h.nome_servico_socioassistencial = 'PAEFI'
    qualify row_number() over (
        partition by m.id_usuario, h.id_unidade
        order by
            m.is_atual desc,
            safe_cast(h.data_cadastro as date) desc nulls last,
            safe_cast(h.data_cancelamento as date) desc nulls last,
            f.id_familia desc
    ) = 1
),

-- 2. Escopo geral por cidadão e pares (cidadão, unidade)
usuarios_creas as (
    select id_usuario from formularios_por_usuario
    union distinct
    select id_usuario from paefi_por_unidade
),

perfil_geral as (
    select
        u.id_usuario,
        coalesce(f.historico, []) as historico
    from usuarios_creas as u
    left join formularios_por_usuario as f on u.id_usuario = f.id_usuario
),

escopo_unidade as (
    select distinct
        p.id_usuario,
        h.id_unidade
    from formularios_por_usuario as p
    cross join unnest(p.historico) as h
    union distinct
    select distinct
        id_usuario,
        id_unidade
    from paefi_por_unidade
),

-- 3. Último formulário de cada assunto por unidade e extração das respostas
ultimos_formularios as (
    select
        p.id_usuario,
        h.id_unidade,
        h.campos,
        case h.titulo_formulario
            {% for assunto, spec in formularios_creas.items() %}
                when '{{ spec.titulo }}' then '{{ assunto }}'
            {% endfor %}
        end as assunto
    from formularios_por_usuario as p
    cross join unnest(p.historico) as h
    qualify row_number() over (
        partition by p.id_usuario, h.id_unidade, assunto
        order by
            h.data_ocorrencia desc nulls last,
            h.data_evolucao desc nulls last,
            h.id_evolucao desc nulls last,
            h.id_evolucao_modulo desc
    ) = 1
),

respostas_extraidas as (
    select distinct
        f.id_usuario,
        f.id_unidade,
        mapa.coluna,
        trim(c.valor) as valor
    from ultimos_formularios as f
    cross join unnest(f.campos) as c
    inner join
        unnest([
            {% for assunto, spec in formularios_creas.items() %}
                {% set outer_last = loop.last %}
                {% for rotulo, coluna in spec.campos %}
                    struct('{{ assunto }}' as assunto, '{{ rotulo }}' as rotulo, '{{ coluna }}' as coluna){% if not (outer_last and loop.last) %},{% endif %}
                {% endfor %}
            {% endfor %}
        ]) as mapa
        on
            f.assunto = mapa.assunto
            and lower(trim(c.label)) = lower(trim(mapa.rotulo))
    where nullif(trim(c.valor), '') is not null
),

respostas_pivotadas as (
    select
        id_usuario,
        id_unidade,
        {% for spec in formularios_creas.values() %}
            {% set outer_last = loop.last %}
            {% for _, coluna in spec.campos %}
                string_agg(if(coluna = '{{ coluna }}', valor, null), ', ' order by valor) as {{ coluna }}{% if not (outer_last and loop.last) %},{% endif %}
            {% endfor %}
        {% endfor %}
    from respostas_extraidas
    group by id_usuario, id_unidade
),

-- 4. Montagem final: perfil CREAS por unidade e agregação por cidadão
perfil_por_unidade as (
    select
        e.id_usuario,
        e.id_unidade,
        struct(
            r.mse_data_inclusao,
            r.mse_medida_aplicada,
            r.mse_status,
            r.mse_tipo_ato_infracional,
            r.mse_adolescente_em_reinfracao,
            r.mse_data_desligamento,
            r.mse_motivo_desligamento,
            r.peti_data_inclusao,
            r.peti_data_desligamento,
            paefi.paefi_data_inclusao,
            paefi.paefi_data_desligamento,
            r.paefi_motivo_desligamento,
            r.penas_alternativas_data_inicio,
            r.penas_alternativas_data_desligamento
        ) as creas
    from escopo_unidade as e
    left join respostas_pivotadas as r
        on
            e.id_usuario = r.id_usuario
            and coalesce(e.id_unidade, -1) = coalesce(r.id_unidade, -1)
    left join paefi_por_unidade as paefi
        on
            e.id_usuario = paefi.id_usuario
            and coalesce(e.id_unidade, -1) = coalesce(paefi.id_unidade, -1)
),

registros_por_usuario as (
    select
        id_usuario,
        array_agg(struct(id_unidade, creas) order by id_unidade) as registros
    from perfil_por_unidade
    group by id_usuario
)

select
    cast(g.id_usuario as string) as id_usuario,
    g as perfil_geral,
    coalesce(r.registros, []) as registros
from perfil_geral as g
left join registros_por_usuario as r on g.id_usuario = r.id_usuario
