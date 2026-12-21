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
{% set status_mse = {
    'acompanhamento': status_base + ['articulando com a rede para psc', 'cumprindo la', 'cumprindo psc', 'psc prevista'] + status_combinados,
    'la': status_base + ['articulando com a rede para psc', 'cumprindo la'],
    'psc': status_base + ['articulando com a rede para psc', 'cumprindo psc', 'psc prevista', 'finalizada psc', 'psc finalizada'],
    'la_psc': status_base + ['psc prevista'] + status_combinados + ['finalizada psc', 'psc finalizada'],
} %}
{% set status_acomp = "'" ~ status_mse.acompanhamento | join("', '") ~ "'" %}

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
                {{ data_ocorrencia_parse('resp.entrada') }} as data_entrada,
                {{ data_ocorrencia_parse('resp.saida') }} as data_saida,
                replace(regexp_replace(regexp_replace(regexp_replace(normalize_and_casefold(resp.medida), r'\s+', ' '), r'^remissão acumulada (de medidas em|com) ', ''), r'\s+e\s+', '+'), ' ', '') as medida,
                regexp_replace(normalize_and_casefold(resp.status), r'\s+', ' ') as status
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
        and f.titulo_formulario in ({% for titulo, _ in tipos_formularios %}'{{ titulo }}'{% if not loop.last %}, {% endif %}{% endfor %})
),

formularios_usuario as (
    select
        f.id_usuario,
        f.id_unidade,
        min(if(f.tipo = 'peti' and f.respostas.data_entrada <= r.data_corte, f.respostas.data_entrada, null)) as peti_data_primeira_inclusao,
        -- A inclusão inicia outra medida mesmo sem status. Só retornos com status o atualizam.
        array_agg(
            if(f.tipo = 'mse' or (f.tipo = 'mse_saida' and f.respostas.status is not null), struct(f.respostas.status), null)
            ignore nulls
            order by f.data_evolucao desc, f.id_evolucao_modulo desc, to_json_string(f.respostas) desc
            limit 1
        )[safe_offset(0)].status as status_mse,
        {% for _, tipo in tipos_formularios %}
            array_agg(
                if(
                    f.tipo = '{{ tipo }}'{% if tipo in ['mse_saida', 'peti_saida'] %} and f.respostas.saida is not null{% endif %},
                    struct(f.data_evolucao, f.respostas.entrada, f.respostas.saida, f.respostas.data_entrada, f.respostas.data_saida, f.respostas.medida),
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

filtros_formularios as (
    select
        f.id_usuario,
        f.id_unidade,
        f.peti_data_primeira_inclusao,
        f.mse.data_entrada as mse_data_entrada,
        f.mse.medida,
        f.status_mse,
        case
            when f.mse.entrada is null then false
            when f.mse.data_entrada is null or (f.mse_saida.saida is not null and f.mse_saida.data_saida is null and f.mse_saida.data_evolucao >= f.mse.data_evolucao) then null
            when f.mse.data_entrada > r.data_corte or date_trunc(if(f.mse_saida.data_saida >= f.mse.data_entrada, f.mse_saida.data_saida, null), month) != r.mes_referencia then false
            when f.mse.medida is null or f.status_mse is null then null
            else f.mse.medida in ('la', 'psc', 'la+psc')
        end as mse_no_periodo,
        case
            when f.peti.entrada is null then false
            when f.peti.data_entrada is null or (f.peti_saida.saida is not null and f.peti_saida.data_saida is null and f.peti_saida.data_evolucao >= f.peti.data_evolucao) then null
            else f.peti.data_entrada <= r.data_corte and coalesce(date_trunc(if(f.peti_saida.data_saida >= f.peti.data_entrada, f.peti_saida.data_saida, null), month) = r.mes_referencia, true)
        end as peti_no_periodo,
        case
            when f.penas.entrada is null then false
            when f.penas.data_entrada is null or (f.penas.saida is not null and f.penas.data_saida is null) then null
            else f.penas.data_entrada <= r.data_corte and f.penas.saida is null
        end as penas_no_periodo
    from formularios_usuario as f
    cross join referencia as r
),

eventos as (
    select
        a.id_usuario,
        a.id_unidade,
        a.id_tipo_atendimento,
        cast(a.data_atendimento as date) as data_evento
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
        countif(e.data_evento >= r.mes_referencia) > 0 as evento_mes,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento not in (55, 56, 73)) > 0 as evento_paefi_mes
    from eventos as e
    cross join referencia as r
    group by e.id_usuario, e.id_unidade
),

operadores_creas as (
    select
        id_login,
        id_unidade
    from {{ ref('dim_operadores') }}
    where tipo_unidade = 'CREAS' and id_unidade is not null
    qualify row_number() over (partition by id_login order by (status_conta_codigo = '1') desc, data_ultimo_acesso desc nulls last, id_unidade asc) = 1
),

paefi_servicos as (
    select
        s.id_familia,
        cast(s.data_cadastro as date) as data_cadastro,
        cast(s.data_cancelamento as date) as data_cancelamento,
        coalesce(s.id_unidade, op.id_unidade) as id_unidade
    from {{ ref('raw_familias_servicos_assistenciais') }} as s
    left join operadores_creas as op on s.id_unidade is null and s.id_login_cadastro = op.id_login
    cross join referencia as r
    where
        s.id_servico_assistencial = 6
        and cast(s.data_cadastro as date) <= r.data_corte
        and (s.data_cancelamento is null or date_trunc(cast(s.data_cancelamento as date), month) = r.mes_referencia)
),

eventos_familia_creas as (
    select
        a.id_familia,
        a.id_unidade,
        1 as prioridade,
        cast(a.data_atendimento as date) as data_evento
    from {{ ref('int_atendimentos') }} as a
    cross join referencia as r
    where a.id_familia is not null and a.id_unidade in (select u.id_unidade from unidades_creas as u) and a.flag_cancelado is distinct from 'S' and cast(a.data_atendimento as date) <= r.data_corte
    union all
    select
        e.id_familia,
        e.id_unidade,
        2 as prioridade,
        cast(e.data_evolucao as date) as data_evento
    from {{ ref('int_evolucoes') }} as e
    cross join referencia as r
    where e.id_familia is not null and e.id_unidade in (select u.id_unidade from unidades_creas as u) and e.data_cancelamento is null and cast(e.data_evolucao as date) <= r.data_corte
),

paefi_unidade_evento as (
    select
        p.id_familia,
        p.data_cadastro,
        e.id_unidade
    from paefi_servicos as p
    inner join eventos_familia_creas as e on p.id_familia = e.id_familia
    where p.id_unidade is null
    qualify row_number() over (
        partition by p.id_familia, p.data_cadastro
        order by abs(date_diff(e.data_evento, p.data_cadastro, day)) asc nulls last, e.prioridade asc, e.data_evento desc nulls last, e.id_unidade asc
    ) = 1
),

paefi as (
    select distinct
        m.id_paciente as id_usuario,
        coalesce(s.id_unidade, ev.id_unidade) as id_unidade
    from paefi_servicos as s
    inner join {{ ref('raw_membros_familia') }} as m on s.id_familia = m.id_familia
    left join paefi_unidade_evento as ev on s.id_unidade is null and s.id_familia = ev.id_familia and s.data_cadastro is not distinct from ev.data_cadastro
    cross join referencia as r
    where
        m.id_paciente is not null
        and coalesce(s.id_unidade, ev.id_unidade) in (select u.id_unidade from unidades_creas as u)
        and greatest(coalesce(cast(m.data_entrada as date), s.data_cadastro), s.data_cadastro, r.mes_referencia)
        <= least(coalesce(cast(m.data_saida as date), r.data_corte), coalesce(s.data_cancelamento, r.data_corte), r.data_corte)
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
    {% for origem in ['filtros_formularios', 'atendimentos', 'paefi'] + (['vivencias'] if ids_vivencias else []) %}
        select
            id_usuario,
            id_unidade
        from {{ origem }}
        {% if not loop.last %}union distinct{% endif %}
    {% endfor %}
)

select
    c.id_usuario,
    c.id_unidade,
    r.mes_referencia,
    {% for nome, condicao in [
        ('flag_mse_cumprimento_la', "f.mse_no_periodo and f.status_mse in (" ~ status_acomp ~ ") and f.medida in ('la', 'la+psc') and regexp_contains(f.status_mse, r'(?:^| )(?:des)?cumprindo la(?: |$)')"),
        ('flag_mse_cumprimento_psc', "f.mse_no_periodo and f.status_mse in (" ~ status_acomp ~ ") and f.medida in ('psc', 'la+psc') and regexp_contains(f.status_mse, r'(?:^| )(?:des)?cumprindo psc(?: |$)|^cumprindo la e psc$')"),
        ('flag_mse_acompanhamento', "f.mse_no_periodo and f.status_mse in (" ~ status_acomp ~ ")"),
        ('flag_mse_inclusao_la', "f.mse_no_periodo and f.mse_data_entrada >= r.mes_referencia and f.medida = 'la' and f.status_mse in ('" ~ status_mse.la | join("', '") ~ "')"),
        ('flag_mse_inclusao_psc', "f.mse_no_periodo and f.mse_data_entrada >= r.mes_referencia and f.medida = 'psc' and f.status_mse in ('" ~ status_mse.psc | join("', '") ~ "')"),
        ('flag_mse_inclusao_la_psc', "f.mse_no_periodo and f.mse_data_entrada >= r.mes_referencia and f.medida = 'la+psc' and f.status_mse in ('" ~ status_mse.la_psc | join("', '") ~ "')"),
    ] %}
        case if(f.id_usuario is null, false, {{ condicao }}) when true then 'Sim' when false then 'Não' end as {{ nome }},
    {% endfor %}
    coalesce(a.tecnicos, 0) as quantidade_atendimentos_tecnicos,
    coalesce(a.individualizados, 0) as quantidade_atendimentos_individualizados,
    coalesce(a.visitas, 0) as quantidade_visitas_domiciliares,
    coalesce(a.participacoes_grupo, 0) as quantidade_participacoes_grupo,
    {% if ids_vivencias %}
        coalesce(v.quantidade, 0) as quantidade_participacoes_vivencias,
        coalesce(greatest(a.ultimo_procedimento_grupo, v.ultima_participacao), a.ultimo_procedimento_grupo, v.ultima_participacao) as data_ultimo_procedimento_participacao,
    {% else %}
        -- Sem catálogo específico, B17 segue a contagem de coletivas do PPA.
        coalesce(a.participacoes_grupo, 0) as quantidade_participacoes_vivencias,
        a.ultimo_procedimento_grupo as data_ultimo_procedimento_participacao,
    {% endif %}
    a.ultimo_individualizado_visita as data_ultimo_atendimento_individualizado_visita,
    f.peti_data_primeira_inclusao,
    case
        when f.id_usuario is null or not f.peti_no_periodo or (a.id_usuario is null {% if ids_vivencias %} and v.id_usuario is null {% endif %}) then 'Não'
        when f.peti_no_periodo is null or u.data_nascimento is null or cast(u.data_nascimento as date) > r.data_corte then null
        when date_add(cast(u.data_nascimento as date), interval 16 year) between r.mes_referencia and last_day(r.mes_referencia) then null
        when date_add(cast(u.data_nascimento as date), interval 16 year) > r.data_corte then 'Sim'
        else 'Não'
    end as flag_peti_acompanhamento,
    if(p.id_usuario is not null and (a.id_usuario is not null {% if ids_vivencias %} or v.id_usuario is not null {% endif %}), 'Sim', 'Não') as flag_paefi_acompanhamento,
    if(p.id_usuario is not null and coalesce(a.evento_paefi_mes, false), 'Sim', 'Não') as flag_paefi_atendido,
    case if(f.id_usuario is null, false, f.penas_no_periodo) when true then 'Sim' when false then 'Não' end as flag_penas_alternativas_cumprimento,
    -- A marcação é da pessoa. O evento delimita a unidade e a competência.
    {% for nome, codigos, faixa in [
        ('abuso_exploracao_sexual', "'01', '18'", 'menor'),
        ('domestica_familiar', "'06', '28'", none),
        ('negligencia_abandono_idoso', "'04'", 'idoso'),
        ('outros_direitos', "'26'", none),
    ] %}
        case
            when not coalesce(a.evento_mes, false) then 'Não'
            when not exists (
                select 1
                from unnest(u.violacoes) as violacao
                where violacao.codigo in ({{ codigos }})
            ) then 'Não'
            {% if faixa %}
                when u.data_nascimento is null or cast(u.data_nascimento as date) > r.data_corte then null
                {% if faixa == 'menor' %}
                    when date_add(cast(u.data_nascimento as date), interval 18 year) <= r.data_corte then 'Não'
                {% else %}
                    when date_add(cast(u.data_nascimento as date), interval 60 year) > r.data_corte then 'Não'
                {% endif %}
            {% endif %}
            else 'Sim'
        end as flag_violacao_{{ nome }}{% if not loop.last %},{% endif %}
    {% endfor %}
from chaves as c
cross join referencia as r
left join filtros_formularios as f on c.id_usuario = f.id_usuario and c.id_unidade = f.id_unidade
left join atendimentos as a on c.id_usuario = a.id_usuario and c.id_unidade = a.id_unidade
left join paefi as p on c.id_usuario = p.id_usuario and c.id_unidade = p.id_unidade
{% if ids_vivencias %}
    left join vivencias as v on c.id_usuario = v.id_usuario and c.id_unidade = v.id_unidade
{% endif %}
left join {{ ref('dim_usuarios') }} as u on c.id_usuario = u.id_usuario
