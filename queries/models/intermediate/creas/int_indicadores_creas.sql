{% set data_corte = var('creas_data_corte', none) %}
{% set data_corte_sql = "current_date('America/Sao_Paulo')" if data_corte is none else "date('" ~ data_corte ~ "')" %}
{% set ids_vivencias = var('creas_ids_atividades_vivencias', []) | map('int') | list %}

{% set tipos_formularios = [
    ('CREAS - MSE - Medidas Socioeducativas', 'mse'),
    ('CREAS - MSE - RETORNO', 'mse_saida'),
    ('CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil', 'peti'),
    ('CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil', 'peti_saida'),
    ('CREAS - Penas e Medidas Alternativas', 'penas'),
] %}

{% set status_base = [
    'óbito', 'óbito sem certidão', 'outra comarca',
    'extinta (somente no mês)', 'prevista para o próximo mês',
] %}
{% set status_combinados = [
    'cumprindo la e psc', 'cumprindo la e articulando psc',
    'cumprindo la e cumprindo psc', 'cumprindo la e descumprindo psc',
    'cumprindo la e extinção de psc', 'cumprindo la e psc finalizada',
    'cumprindo la e psc prevista', 'cumprindo la e psc prevista para o próximo mês',
    'cumprindo la e psc suspensa', 'cumprindo psc e descumprindo la',
    'descumprindo la e cumprindo psc', 'extinta la e cumprindo psc',
    'extinta la e articulando psc', 'extinta la e psc prevista',
] %}
{# O conjunto de B12 difere dos conjuntos de inclusão de B13-B15; descumprimento puro fica fora. #}
{% set status_mse = {
    'acompanhamento': status_base + ['articulando com a rede para psc', 'cumprindo la', 'cumprindo psc', 'psc prevista'] + status_combinados,
    'la': status_base + ['articulando com a rede para psc', 'cumprindo la'],
    'psc': status_base + ['articulando com a rede para psc', 'cumprindo psc', 'psc prevista', 'finalizada psc', 'psc finalizada'],
    'la_psc': status_base + ['psc prevista'] + status_combinados + ['finalizada psc', 'psc finalizada'],
} %}

with referencia as (
    select
        {{ data_corte_sql }} as data_corte,
        date_trunc({{ data_corte_sql }}, month) as mes_referencia
),

unidades_creas as (
    select id_unidade
    from {{ ref('dim_unidades') }}
    where tipo_unidade = 'CREAS'
),

formularios as (
    select
        f.id_usuario,
        f.id_unidade,
        f.data_evolucao,
        f.id_evolucao_modulo,
        case f.titulo_formulario
            {% for titulo, tipo in tipos_formularios %}
                when '{{ titulo }}' then '{{ tipo }}'
            {% endfor %}
        end as tipo,
        (
            select as struct
                resp.entrada,
                resp.saida,
                resp.medida,
                resp.status,
                {{ data_ocorrencia_parse('resp.entrada') }} as data_entrada,
                {{ data_ocorrencia_parse('resp.saida') }} as data_saida
            from (
                select
                    max(if(campo.rotulo in ('data de inclusão no mse', 'data da inclusão no peti', 'data de início da prestação de serviços'), campo.valor, null)) as entrada,
                    max(if(campo.rotulo in ('data do desligamento', 'data do desligamento do peti'), campo.valor, null)) as saida,
                    max(if(campo.rotulo = 'medida aplicada', campo.valor, null)) as medida,
                    max(if(campo.rotulo = 'em caso de cumprimento de mse, qual o status?', campo.valor, null)) as status
                from (
                    select
                        regexp_replace(lower(trim(c.label)), r':\s*$', '') as rotulo,
                        nullif(trim(c.valor), '') as valor
                    from unnest(f.campos) as c
                ) as campo
            ) as resp
        ) as respostas
    from {{ ref('int_formularios') }} as f
    cross join referencia as r
    where
        f.id_unidade in (select u.id_unidade from unidades_creas as u)
        and cast(f.data_evolucao as date) <= r.data_corte
        and f.titulo_formulario in (
            {% for titulo, _ in tipos_formularios %}
                '{{ titulo }}'{% if not loop.last %},{% endif %}
            {% endfor %}
        )
),

formularios_usuario as (
    select
        f.id_usuario,
        f.id_unidade,
        min(if(f.tipo = 'peti' and f.respostas.data_entrada <= r.data_corte, f.respostas.data_entrada, null)) as peti_data_primeira_inclusao,
        -- O status mais recente pode vir tanto do formulário de inclusão quanto do retorno MSE.
        array_agg(
            if(f.tipo in ('mse', 'mse_saida') and f.respostas.status is not null, f.respostas.status, null)
            ignore nulls
            order by f.data_evolucao desc, f.id_evolucao_modulo desc, to_json_string(f.respostas) desc
            limit 1
        )[safe_offset(0)] as mse_status_atual,
        {% for _, tipo in tipos_formularios %}
            array_agg(
                if(
                    f.tipo = '{{ tipo }}'
                    {% if tipo in ['mse_saida', 'peti_saida'] %}
                        and f.respostas.saida is not null
                    {% endif %},
                    struct(f.data_evolucao, f.respostas),
                    null
                )
                ignore nulls
                order by f.data_evolucao desc, f.id_evolucao_modulo desc, to_json_string(f.respostas) desc
                limit 1
            )[safe_offset(0)] as {{ tipo }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from formularios as f
    cross join referencia as r
    group by f.id_usuario, f.id_unidade
),

medidas as (
    select
        f.id_usuario,
        f.id_unidade,
        f.peti_data_primeira_inclusao,
        f.mse,
        f.peti,
        f.penas,
        replace(
            regexp_replace(
                regexp_replace(
                    regexp_replace(normalize_and_casefold(f.mse.respostas.medida), r'\s+', ' '),
                    r'^remissão acumulada (de medidas em|com) ',
                    ''
                ),
                r'\s+e\s+',
                '+'
            ),
            ' ',
            ''
        ) as medida,
        regexp_replace(normalize_and_casefold(f.mse_status_atual), r'\s+', ' ') as status_mse,
        if(f.mse_saida.respostas.data_saida >= f.mse.respostas.data_entrada, f.mse_saida.respostas.data_saida, null) as mse_data_saida,
        if(f.peti_saida.respostas.data_saida >= f.peti.respostas.data_entrada, f.peti_saida.respostas.data_saida, null) as peti_data_saida,
        f.mse_saida.respostas.saida is not null
        and f.mse_saida.respostas.data_saida is null
        and f.mse_saida.data_evolucao >= f.mse.data_evolucao as mse_saida_invalida,
        f.peti_saida.respostas.saida is not null
        and f.peti_saida.respostas.data_saida is null
        and f.peti_saida.data_evolucao >= f.peti.data_evolucao as peti_saida_invalida
    from formularios_usuario as f
),

filtros_formularios as (
    select
        m.id_usuario,
        m.id_unidade,
        m.peti_data_primeira_inclusao,
        m.mse.respostas.data_entrada as mse_data_entrada,
        m.medida,
        m.status_mse,
        case
            when m.mse.respostas.entrada is null then false
            when m.mse.respostas.data_entrada is null or m.mse_saida_invalida then null
            when m.mse.respostas.data_entrada > r.data_corte or date_trunc(m.mse_data_saida, month) != r.mes_referencia then false
            when m.medida is null or m.status_mse is null then null
            else m.medida in ('la', 'psc', 'la+psc')
        end as mse_no_periodo,
        case
            when m.peti.respostas.entrada is null then false
            when m.peti.respostas.data_entrada is null or m.peti_saida_invalida then null
            else m.peti.respostas.data_entrada <= r.data_corte and (
                m.peti_data_saida is null or date_trunc(m.peti_data_saida, month) = r.mes_referencia
            )
        end as peti_no_periodo,
        case
            when m.penas.respostas.entrada is null then false
            when m.penas.respostas.data_entrada is null then null
            when m.penas.respostas.saida is not null and m.penas.respostas.data_saida is null then null
            else m.penas.respostas.data_entrada <= r.data_corte and m.penas.respostas.saida is null
        end as penas_no_periodo
    from medidas as m
    cross join referencia as r
),

eventos as (
    -- IDs do catálogo AcolheRio correspondentes às seis modalidades do B16 e aos procedimentos CREAS.
    select
        a.id_usuario,
        a.id_unidade,
        cast(a.data_atendimento as date) as data_evento,
        a.id_tipo_atendimento
    from {{ ref('int_atendimentos') }} as a
    cross join referencia as r
    where
        a.id_unidade in (select u.id_unidade from unidades_creas as u)
        and a.id_usuario is not null
        and a.id_atendimento_modulo is not null
        and a.flag_cancelado is distinct from 'S'
        and a.id_tipo_atendimento in (51, 52, 53, 54, 55, 56, 57, 73, 95)
        and cast(a.data_atendimento as date) between date_sub(r.mes_referencia, interval 5 month) and r.data_corte
        and coalesce(cast(a.data_cadastro_atendimento as date), cast(a.data_atendimento as date)) <= r.data_corte
    qualify row_number() over (
        partition by a.id_usuario, a.id_unidade, a.id_atendimento_modulo
        order by a.data_cadastro_atendimento desc, a.data_atendimento desc, a.id_tipo_atendimento asc
    ) = 1
),

atendimentos as (
    select
        e.id_usuario,
        e.id_unidade,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento in (51, 53, 54, 55, 56, 57)) as tecnicos,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento in (51, 53, 56)) as individualizados,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento = 57) as visitas,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento in (54, 55)) as participacoes_grupo,
        max(if(e.id_tipo_atendimento in (51, 53, 56, 57), e.data_evento, null)) as ultimo_individualizado_visita,
        max(if(e.id_tipo_atendimento in (52, 54, 55, 73, 95), e.data_evento, null)) as ultimo_procedimento_grupo,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento not in (55, 56, 73)) > 0 as evento_paefi_mes
    from eventos as e
    cross join referencia as r
    group by e.id_usuario, e.id_unidade
),

-- Episódios PAEFI cadastrados antes de 2026-03-02 vieram sem id_unidade na origem;
-- infere a unidade CREAS pelo operador cadastrante e, em fallback, pelo evento CREAS mais próximo.
operadores_creas as (
    select
        id_login,
        id_unidade
    from {{ ref('dim_operadores') }}
    where
        tipo_unidade = 'CREAS'
        and id_unidade is not null
    qualify row_number() over (
        partition by id_login
        order by (status_conta_codigo = 'A') desc, data_ultimo_acesso desc nulls last, id_unidade asc
    ) = 1
),

eventos_familia_creas as (
    select
        a.id_familia,
        a.id_unidade,
        cast(a.data_atendimento as date) as data_evento,
        1 as prioridade
    from {{ ref('int_atendimentos') }} as a
    cross join referencia as r
    where
        a.id_familia is not null
        and a.id_unidade in (select u.id_unidade from unidades_creas as u)
        and a.flag_cancelado is distinct from 'S'
        and cast(a.data_atendimento as date) <= r.data_corte
    union all
    select
        e.id_familia,
        e.id_unidade,
        cast(e.data_evolucao as date) as data_evento,
        2 as prioridade
    from {{ ref('int_evolucoes') }} as e
    cross join referencia as r
    where
        e.id_familia is not null
        and e.id_unidade in (select u.id_unidade from unidades_creas as u)
        and e.data_cancelamento is null
        and cast(e.data_evolucao as date) <= r.data_corte
),

paefi_unidade_evento as (
    select
        p.id_familia,
        p.data_cadastro,
        e.id_unidade
    from (
        select distinct
            id_familia,
            cast(data_cadastro as date) as data_cadastro
        from {{ ref('raw_familias_servicos_assistenciais') }}
        where
            id_servico_assistencial = 6
            and id_unidade is null
    ) as p
    inner join eventos_familia_creas as e on p.id_familia = e.id_familia
    qualify row_number() over (
        partition by p.id_familia, p.data_cadastro
        order by
            abs(date_diff(e.data_evento, p.data_cadastro, day)) asc nulls last,
            e.prioridade asc,
            e.data_evento desc nulls last,
            e.id_unidade asc
    ) = 1
),

paefi as (
    select distinct
        m.id_paciente as id_usuario,
        coalesce(s.id_unidade, op.id_unidade, ev.id_unidade) as id_unidade
    from {{ ref('raw_familias_servicos_assistenciais') }} as s
    inner join {{ ref('raw_membros_familia') }} as m on s.id_familia = m.id_familia
    left join operadores_creas as op on s.id_unidade is null and s.id_login_cadastro = op.id_login
    left join paefi_unidade_evento as ev
        on
            s.id_unidade is null
            and op.id_unidade is null
            and s.id_familia = ev.id_familia
            and cast(s.data_cadastro as date) is not distinct from ev.data_cadastro
    cross join referencia as r
    where
        m.id_paciente is not null
        and coalesce(s.id_unidade, op.id_unidade, ev.id_unidade) in (select u.id_unidade from unidades_creas as u)
        and s.id_servico_assistencial = 6
        and cast(s.data_cadastro as date) <= r.data_corte
        and (s.data_cancelamento is null or date_trunc(cast(s.data_cancelamento as date), month) = r.mes_referencia)
        and greatest(coalesce(cast(m.data_entrada as date), cast(s.data_cadastro as date)), cast(s.data_cadastro as date), r.mes_referencia)
        <= least(coalesce(cast(m.data_saida as date), r.data_corte), coalesce(cast(s.data_cancelamento as date), r.data_corte), r.data_corte)
),

{% if ids_vivencias %}
    vivencias as (
        select
            p.id_usuario,
            p.id_unidade,
            count(distinct if(cast(p.data_presenca as date) >= r.mes_referencia, p.id_presenca, null)) as quantidade,
            max(cast(p.data_presenca as date)) as ultima_participacao
        from {{ ref('fct_presencas_usuarios') }} as p
        cross join referencia as r
        where
            p.id_unidade in (select u.id_unidade from unidades_creas as u)
            and p.id_usuario is not null
            and p.id_atividade in ({{ ids_vivencias | join(', ') }})
            and cast(p.data_presenca as date) between date_sub(r.mes_referencia, interval 5 month) and r.data_corte
        group by p.id_usuario, p.id_unidade
    ),
{% endif %}

chaves as (
    select
        id_usuario,
        id_unidade
    from filtros_formularios
    union distinct
    select
        id_usuario,
        id_unidade
    from atendimentos
    union distinct
    select
        id_usuario,
        id_unidade
    from paefi
    {% if ids_vivencias %}
        union distinct
        select
            id_usuario,
            id_unidade
        from vivencias
    {% endif %}
)

select
    c.id_usuario,
    c.id_unidade,
    r.mes_referencia,
    {% for medida, padrao in [
        ('la', '(?:^| )(?:des)?cumprindo la(?: |$)'),
        ('psc', '(?:^| )(?:des)?cumprindo psc(?: |$)|^cumprindo la e psc$'),
    ] %}
        case if(
            f.id_usuario is null,
            false,
            f.mse_no_periodo and f.status_mse in ({{ "'" ~ status_mse.acompanhamento | join("', '") ~ "'" }})
            and f.medida in ('{{ medida }}', 'la+psc')
            and regexp_contains(f.status_mse, r'{{ padrao }}')
        )
            when true then 'Sim'
            when false then 'Não'
        end as flag_mse_cumprimento_{{ medida }},
    {% endfor %}
    case if(f.id_usuario is null, false, f.mse_no_periodo and f.status_mse in ({{ "'" ~ status_mse.acompanhamento | join("', '") ~ "'" }}))
        when true then 'Sim'
        when false then 'Não'
    end as flag_mse_acompanhamento,
    {% for sufixo, medida in [('la', 'la'), ('psc', 'psc'), ('la_psc', 'la+psc')] %}
        case if(
            f.id_usuario is null,
            false,
            f.mse_no_periodo and f.mse_data_entrada >= r.mes_referencia
            and f.medida = '{{ medida }}' and f.status_mse in ({{ "'" ~ status_mse[sufixo] | join("', '") ~ "'" }})
        )
            when true then 'Sim'
            when false then 'Não'
        end as flag_mse_inclusao_{{ sufixo }},
    {% endfor %}
    coalesce(a.tecnicos, 0) as quantidade_atendimentos_tecnicos,
    coalesce(a.individualizados, 0) as quantidade_atendimentos_individualizados,
    coalesce(a.visitas, 0) as quantidade_visitas_domiciliares,
    coalesce(a.participacoes_grupo, 0) as quantidade_participacoes_grupo,
    {% if ids_vivencias %}
        coalesce(v.quantidade, 0) as quantidade_participacoes_vivencias,
        coalesce(greatest(a.ultimo_procedimento_grupo, v.ultima_participacao), a.ultimo_procedimento_grupo, v.ultima_participacao) as data_ultimo_procedimento_participacao,
    {% else %}
        cast(null as int64) as quantidade_participacoes_vivencias,
        a.ultimo_procedimento_grupo as data_ultimo_procedimento_participacao,
    {% endif %}
    a.ultimo_individualizado_visita as data_ultimo_atendimento_individualizado_visita,
    f.peti_data_primeira_inclusao,
    case
        when f.id_usuario is null or not f.peti_no_periodo then 'Não'
        when a.id_usuario is null {% if ids_vivencias %} and v.id_usuario is null {% endif %} then 'Não'
        when f.peti_no_periodo is null then null
        when u.data_nascimento is null or cast(u.data_nascimento as date) > r.data_corte then null
        -- O PPA pede a inclusão de aniversariantes. Quem completa 16 no mês ainda requer homologação.
        when date_add(cast(u.data_nascimento as date), interval 16 year) between r.mes_referencia and last_day(r.mes_referencia) then null
        when date_add(cast(u.data_nascimento as date), interval 16 year) > r.data_corte then 'Sim'
        else 'Não'
    end as flag_peti_acompanhamento,
    if(
        p.id_usuario is not null and (a.id_usuario is not null {% if ids_vivencias %} or v.id_usuario is not null {% endif %}),
        'Sim',
        'Não'
    ) as flag_paefi_acompanhamento,
    if(p.id_usuario is not null and coalesce(a.evento_paefi_mes, false), 'Sim', 'Não') as flag_paefi_atendido,
    case
        when f.id_usuario is null or not f.penas_no_periodo then 'Não'
        when f.penas_no_periodo then 'Sim'
    end as flag_penas_alternativas_cumprimento
from chaves as c
cross join referencia as r
left join filtros_formularios as f on c.id_usuario = f.id_usuario and c.id_unidade = f.id_unidade
left join atendimentos as a on c.id_usuario = a.id_usuario and c.id_unidade = a.id_unidade
left join paefi as p on c.id_usuario = p.id_usuario and c.id_unidade = p.id_unidade
{% if ids_vivencias %}
    left join vivencias as v on c.id_usuario = v.id_usuario and c.id_unidade = v.id_unidade
{% endif %}
left join {{ ref('dim_usuarios') }} as u on c.id_usuario = u.id_usuario
