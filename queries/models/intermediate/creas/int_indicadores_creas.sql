{% set data_corte = var('creas_data_corte', none) %}
{% set ids_vivencias = var('creas_ids_atividades_vivencias', []) | map('int') | list %}

with referencia as (
    select
        data_corte,
        date_trunc(data_corte, month) as mes_referencia
    from (
        select
            {% if data_corte is none %}
                current_date('America/Sao_Paulo')
            {% else %}
                date('{{ data_corte }}')
            {% endif %} as data_corte
    )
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
            when 'CREAS - MSE - Medidas Socioeducativas' then 'mse'
            when 'CREAS - MSE - RETORNO' then 'mse_saida'
            when 'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil' then 'peti'
            when 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil' then 'peti_saida'
            when 'CREAS - Penas e Medidas Alternativas' then 'penas'
        end as tipo,
        (
            select as struct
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
        ) as respostas
    from {{ ref('int_formularios') }} as f
    cross join referencia as r
    where
        f.id_unidade in (select u.id_unidade from unidades_creas as u)
        and cast(f.data_evolucao as date) <= r.data_corte
        and f.titulo_formulario in (
            'CREAS - MSE - Medidas Socioeducativas',
            'CREAS - MSE - RETORNO',
            'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil',
            'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil',
            'CREAS - Penas e Medidas Alternativas'
        )
),

formularios_datados as (
    select
        f.*,
        {{ data_ocorrencia_parse('respostas.entrada') }} as data_entrada,
        {{ data_ocorrencia_parse('respostas.saida') }} as data_saida
    from formularios as f
),

formularios_usuario as (
    select
        f.id_usuario,
        f.id_unidade,
        min(if(f.tipo = 'peti' and f.data_entrada <= r.data_corte, f.data_entrada, null)) as peti_data_primeira_inclusao,
        {% for tipo in ['mse', 'mse_saida', 'peti', 'peti_saida', 'penas'] %}
            array_agg(
                if(f.tipo = '{{ tipo }}', struct(f.data_entrada, f.data_saida, f.data_evolucao, f.respostas), null)
                ignore nulls
                order by f.data_evolucao desc, f.id_evolucao_modulo desc, to_json_string(f.respostas) desc
                limit 1
            )[safe_offset(0)] as {{ tipo }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from formularios_datados as f
    cross join referencia as r
    group by f.id_usuario, f.id_unidade
),

medidas as (
    select
        f.*,
        replace(
            regexp_replace(
                regexp_replace(normalize_and_casefold(f.mse.respostas.medida), r'\s+', ' '),
                r'^remissão acumulada (de medidas em|com) ',
                ''
            ),
            ' ',
            ''
        ) as medida,
        regexp_replace(normalize_and_casefold(f.mse.respostas.status), r'\s+', ' ') as status_mse,
        if(f.mse_saida.data_saida >= f.mse.data_entrada, f.mse_saida.data_saida, null) as mse_data_saida,
        if(f.peti_saida.data_saida >= f.peti.data_entrada, f.peti_saida.data_saida, null) as peti_data_saida,
        f.mse_saida.respostas.saida is not null and f.mse_saida.data_saida is null
        and f.mse_saida.data_evolucao >= f.mse.data_evolucao as mse_saida_invalida,
        f.peti_saida.respostas.saida is not null and f.peti_saida.data_saida is null
        and f.peti_saida.data_evolucao >= f.peti.data_evolucao as peti_saida_invalida
    from formularios_usuario as f
),

status_mse as (
    -- O conjunto de B12 difere dos conjuntos de inclusão de B13–B15.
    select
        [
            'articulando com a rede para psc', 'cumprindo la', 'cumprindo la e articulando psc',
            'cumprindo la e cumprindo psc', 'cumprindo la e descumprindo psc', 'cumprindo la e extinção de psc',
            'cumprindo la e psc finalizada', 'cumprindo la e psc prevista para o próximo mês', 'cumprindo la e psc suspensa',
            'cumprindo psc', 'cumprindo psc e descumprindo la', 'descumprindo la e cumprindo psc',
            'óbito', 'óbito sem certidão', 'outra comarca', 'extinta la e cumprindo psc',
            'extinta la e articulando psc', 'extinta (somente no mês)', 'prevista para o próximo mês'
        ] as acompanhamento,
        [
            'articulando com a rede para psc', 'cumprindo la', 'óbito', 'óbito sem certidão', 'outra comarca',
            'extinta (somente no mês)', 'prevista para o próximo mês'
        ] as la,
        [
            'articulando com a rede para psc', 'cumprindo psc', 'óbito', 'óbito sem certidão', 'outra comarca',
            'extinta (somente no mês)', 'finalizada psc', 'prevista para o próximo mês'
        ] as psc,
        [
            'cumprindo la e articulando psc', 'cumprindo la e cumprindo psc', 'cumprindo la e descumprindo psc',
            'cumprindo la e extinção de psc', 'cumprindo la e psc finalizada',
            'cumprindo la e psc prevista para o próximo mês', 'cumprindo la e psc suspensa',
            'cumprindo psc e descumprindo la', 'descumprindo la e cumprindo psc',
            'óbito', 'óbito sem certidão', 'outra comarca', 'extinta la e cumprindo psc',
            'extinta la e articulando psc', 'extinta (somente no mês)', 'finalizada psc', 'prevista para o próximo mês'
        ] as la_psc
),

filtros_formularios as (
    select
        m.*,
        case
            when m.mse.respostas.entrada is null then false
            when m.mse.data_entrada is null or m.mse_saida_invalida then null
            when m.mse.data_entrada > r.data_corte or date_trunc(m.mse_data_saida, month) != r.mes_referencia then false
            when m.medida is null or m.status_mse is null then null
            else m.medida in ('la', 'psc', 'la+psc')
        end as mse_no_periodo,
        case
            when m.peti.respostas.entrada is null then false
            when m.peti.data_entrada is null or m.peti_saida_invalida then null
            else m.peti.data_entrada <= r.data_corte and (
                m.peti_data_saida is null or date_trunc(m.peti_data_saida, month) = r.mes_referencia
            )
        end as peti_no_periodo,
        case
            when m.penas.respostas.entrada is null then false
            when m.penas.data_entrada is null then null
            when m.penas.respostas.saida is not null and m.penas.data_saida is null then null
            else m.penas.data_entrada <= r.data_corte and m.penas.respostas.saida is null
        end as penas_no_periodo
    from medidas as m
    cross join referencia as r
),

eventos as (
    -- IDs do catálogo AcolheRio correspondentes às seis modalidades do B16 e aos procedimentos CREAS.
    select
        a.id_usuario,
        a.id_unidade,
        a.id_atendimento_modulo,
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
        count(distinct if(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento in (51, 53, 56), e.id_atendimento_modulo, null)) as individualizados,
        count(distinct if(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento = 57, e.id_atendimento_modulo, null)) as visitas,
        count(distinct if(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento in (54, 55), e.id_atendimento_modulo, null)) as participacoes_grupo,
        max(if(e.id_tipo_atendimento in (51, 53, 56, 57), e.data_evento, null)) as ultimo_individualizado_visita,
        max(if(e.id_tipo_atendimento in (52, 54, 55, 73, 95), e.data_evento, null)) as ultimo_procedimento_grupo,
        countif(e.data_evento >= r.mes_referencia and e.id_tipo_atendimento not in (55, 56, 73)) > 0 as evento_paefi_mes
    from eventos as e
    cross join referencia as r
    group by e.id_usuario, e.id_unidade
),

paefi as (
    select
        m.id_paciente as id_usuario,
        s.id_unidade
    from {{ ref('int_servicos_agregados') }} as f
    inner join {{ ref('raw_membros_familia') }} as m on f.id_familia = m.id_familia
    cross join unnest(f.servicos_historico) as s
    cross join referencia as r
    where
        m.id_paciente is not null
        and s.id_unidade in (select u.id_unidade from unidades_creas as u)
        and s.id_servico_assistencial = 6
        and cast(s.data_cadastro as date) <= r.data_corte
        and (s.data_cancelamento is null or date_trunc(cast(s.data_cancelamento as date), month) = r.mes_referencia)
        and greatest(coalesce(cast(m.data_entrada as date), cast(s.data_cadastro as date)), cast(s.data_cadastro as date), r.mes_referencia)
        <= least(coalesce(cast(m.data_saida as date), r.data_corte), coalesce(cast(s.data_cancelamento as date), r.data_corte), r.data_corte)
    group by m.id_paciente, s.id_unidade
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
    {% for medida in ['la', 'psc'] %}
        case
            when f.id_usuario is null then false
            else
                f.mse_no_periodo and f.status_mse in unnest(s.acompanhamento)
                and f.medida in ('{{ medida }}', 'la+psc')
                and regexp_contains(f.status_mse, r'(?:^| )(?:des)?cumprindo {{ medida }}(?: |$)')
        end as flag_mse_cumprimento_{{ medida }},
    {% endfor %}
    if(f.id_usuario is null, false, f.mse_no_periodo and f.status_mse in unnest(s.acompanhamento)) as flag_mse_acompanhamento,
    {% for sufixo, medida in [('la', 'la'), ('psc', 'psc'), ('la_psc', 'la+psc')] %}
        if(
            f.id_usuario is null, false, f.mse_no_periodo
            and f.mse.data_entrada >= r.mes_referencia
            and f.medida = '{{ medida }}' and f.status_mse in unnest(s.{{ sufixo }})
        ) as flag_mse_inclusao_{{ sufixo }},
    {% endfor %}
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
        when f.id_usuario is null or not f.peti_no_periodo then false
        when a.id_usuario is null {% if ids_vivencias %} and v.id_usuario is null {% endif %} then false
        when f.peti_no_periodo is null then null
        when u.data_nascimento is null or cast(u.data_nascimento as date) > r.data_corte then null
        -- O PPA pede a inclusão de aniversariantes. Quem completa 16 no mês ainda requer homologação.
        when date_add(cast(u.data_nascimento as date), interval 16 year) between r.mes_referencia and last_day(r.mes_referencia) then null
        else date_add(cast(u.data_nascimento as date), interval 16 year) > r.data_corte
    end as flag_peti_acompanhamento,
    p.id_usuario is not null and (
        a.id_usuario is not null
        {% if ids_vivencias %} or v.id_usuario is not null {% endif %}
    ) as flag_paefi_acompanhamento,
    p.id_usuario is not null and coalesce(a.evento_paefi_mes, false) as flag_paefi_atendido,
    if(f.id_usuario is null, false, f.penas_no_periodo) as flag_penas_alternativas_cumprimento
from chaves as c
cross join referencia as r
cross join status_mse as s
left join filtros_formularios as f on c.id_usuario = f.id_usuario and c.id_unidade = f.id_unidade
left join atendimentos as a on c.id_usuario = a.id_usuario and c.id_unidade = a.id_unidade
left join paefi as p on c.id_usuario = p.id_usuario and c.id_unidade = p.id_unidade
{% if ids_vivencias %}
    left join vivencias as v on c.id_usuario = v.id_usuario and c.id_unidade = v.id_unidade
{% endif %}
left join {{ ref('dim_usuarios') }} as u on c.id_usuario = u.id_usuario
