{{ config(tags=['planilha_unificada', 'pu_dimensoes']) }}

with
-- 1. Formulários CREAS dos cidadãos válidos
formularios as (
    select
        f.id_usuario,
        f.id_unidade,
        f.id_evolucao,
        f.id_evolucao_modulo,
        f.data_ocorrencia,
        f.origem_data_ocorrencia,
        f.data_evolucao,
        f.id_familia,
        f.titulo_formulario,
        f.campos,
        (select as struct f.* except (id_usuario)) as registro
    from {{ ref('int_formularios') }} as f
    inner join {{ ref('dim_usuarios') }} as u on f.id_usuario = u.id_usuario
    where
        f.titulo_formulario in (
            'CREAS - MSE - Medidas Socioeducativas',
            'CREAS - MSE - RETORNO',
            'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil',
            'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil',
            'CREAS - PAEFI - RETORNO - Plano de Acompanhamento Familiar',
            'CREAS - Penas e Medidas Alternativas'
        )
),

-- 2. Formulários mais recentes de MSE e PETI (inclusões e desligamentos preenchidos)
-- Desligamentos exigem campo preenchido para evitar que retornos em branco sobrescrevam o desligamento.
ultimos_formularios as (
    select
        f.id_usuario,
        f.id_unidade,
        f.titulo_formulario,
        f.data_evolucao,
        f.campos
    from formularios as f
    where
        f.titulo_formulario in (
            'CREAS - MSE - Medidas Socioeducativas',
            'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil'
        )
        or (
            f.titulo_formulario = 'CREAS - MSE - RETORNO'
            and exists (
                select 1
                from unnest(f.campos) as c
                where
                    lower(trim(c.label)) in ('data do desligamento', 'motivo do desligamento')
                    and nullif(trim(c.valor), '') is not null
            )
        )
        or (
            f.titulo_formulario = 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil'
            and exists (
                select 1
                from unnest(f.campos) as c
                where
                    lower(trim(c.label)) = 'data do desligamento do peti'
                    and nullif(trim(c.valor), '') is not null
            )
        )
    qualify row_number() over (
        partition by f.id_usuario, f.id_unidade, f.titulo_formulario
        order by f.data_ocorrencia desc nulls last, f.data_evolucao desc nulls last, f.id_evolucao desc nulls last, f.id_evolucao_modulo desc
    ) = 1
),

respostas_campos as (
    select distinct
        f.id_usuario,
        f.id_unidade,
        f.titulo_formulario,
        f.data_evolucao,
        case
            when f.titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and lower(trim(c.label)) = 'data de inclusão no mse' then 'mse_data_inclusao'
            when f.titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and lower(trim(c.label)) = 'medida aplicada' then 'mse_medida_aplicada'
            when f.titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and lower(trim(c.label)) = 'tipo de ato infracional' then 'mse_tipo_ato_infracional'
            when f.titulo_formulario = 'CREAS - MSE - RETORNO' and lower(trim(c.label)) = 'data do desligamento' then 'mse_data_desligamento'
            when f.titulo_formulario = 'CREAS - MSE - RETORNO' and lower(trim(c.label)) = 'motivo do desligamento' then 'mse_motivo_desligamento'
            when f.titulo_formulario = 'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil' and lower(trim(c.label)) = 'data da inclusão no peti' then 'peti_data_inclusao'
            when f.titulo_formulario = 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil' and lower(trim(c.label)) = 'data do desligamento do peti' then 'peti_data_desligamento'
        end as campo,
        nullif(trim(c.valor), '') as valor,
        {{ data_ocorrencia_parse('c.valor') }} as data_informada
    from ultimos_formularios as f
    left join unnest(f.campos) as c
),

respostas as (
    select
        id_usuario,
        id_unidade,
        string_agg(if(campo = 'mse_data_inclusao', valor, null), ', ' order by valor) as mse_data_inclusao,
        min(if(campo = 'mse_data_inclusao', data_informada, null)) as mse_inclusao_dt,
        max(if(titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas', data_evolucao, null)) as mse_inclusao_evolucao,
        string_agg(if(campo = 'mse_medida_aplicada', valor, null), ', ' order by valor) as mse_medida_aplicada,
        string_agg(if(campo = 'mse_tipo_ato_infracional', valor, null), ', ' order by valor) as mse_tipo_ato_infracional,
        string_agg(if(campo = 'mse_data_desligamento', valor, null), ', ' order by valor) as mse_data_desligamento,
        min(if(campo = 'mse_data_desligamento', data_informada, null)) as mse_desligamento_dt,
        max(if(titulo_formulario = 'CREAS - MSE - RETORNO', data_evolucao, null)) as mse_desligamento_evolucao,
        string_agg(if(campo = 'mse_motivo_desligamento', valor, null), ', ' order by valor) as mse_motivo_desligamento,
        string_agg(if(campo = 'peti_data_inclusao', valor, null), ', ' order by valor) as peti_data_inclusao,
        min(if(campo = 'peti_data_inclusao', data_informada, null)) as peti_inclusao_dt,
        max(if(titulo_formulario = 'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil', data_evolucao, null)) as peti_inclusao_evolucao,
        string_agg(if(campo = 'peti_data_desligamento', valor, null), ', ' order by valor) as peti_data_desligamento,
        min(if(campo = 'peti_data_desligamento', data_informada, null)) as peti_desligamento_dt,
        max(if(titulo_formulario = 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil', data_evolucao, null)) as peti_desligamento_evolucao
    from respostas_campos
    group by id_usuario, id_unidade
),

-- 3. Último preenchimento por evolução: status/reinfração MSE e início/desligamento de Penas Alternativas
-- Ordena por data_evolucao antes de data_ocorrencia para que atualizações posteriores com data
-- retroativa não sejam sobrescritas por retornos de acompanhamento anteriores sem data.
ultimos_campos_evolucao as (
    select
        f.id_usuario,
        f.id_unidade,
        f.data_evolucao,
        f.data_ocorrencia,
        f.id_evolucao,
        f.id_evolucao_modulo,
        case
            when
                f.titulo_formulario in ('CREAS - MSE - Medidas Socioeducativas', 'CREAS - MSE - RETORNO')
                and lower(trim(c.label)) = 'em caso de cumprimento de mse, qual o status?'
                then 'mse_status'
            when
                f.titulo_formulario in ('CREAS - MSE - Medidas Socioeducativas', 'CREAS - MSE - RETORNO')
                and lower(trim(c.label)) = 'adolescente em reinfração?'
                then 'mse_reinfracao'
            when
                f.titulo_formulario = 'CREAS - Penas e Medidas Alternativas'
                and lower(trim(c.label)) = 'data de início da prestação de serviços'
                then 'penas_inicio'
            when
                f.titulo_formulario = 'CREAS - Penas e Medidas Alternativas'
                and lower(trim(c.label)) = 'data do desligamento'
                then 'penas_desligamento'
        end as campo,
        string_agg(distinct nullif(trim(c.valor), ''), ', ' order by nullif(trim(c.valor), '')) as valor,
        min({{ data_ocorrencia_parse('c.valor') }}) as data_informada
    from formularios as f
    cross join unnest(f.campos) as c
    where
        nullif(trim(c.valor), '') is not null
        and (
            (
                f.titulo_formulario in ('CREAS - MSE - Medidas Socioeducativas', 'CREAS - MSE - RETORNO')
                and lower(trim(c.label)) in ('em caso de cumprimento de mse, qual o status?', 'adolescente em reinfração?')
            )
            or (
                f.titulo_formulario = 'CREAS - Penas e Medidas Alternativas'
                and lower(trim(c.label)) in ('data de início da prestação de serviços', 'data do desligamento')
            )
        )
    group by f.id_usuario, f.id_unidade, f.data_evolucao, f.data_ocorrencia, f.id_evolucao, f.id_evolucao_modulo, campo
    qualify row_number() over (
        partition by f.id_usuario, f.id_unidade, campo
        order by f.data_evolucao desc nulls last, f.data_ocorrencia desc nulls last, f.id_evolucao desc nulls last, f.id_evolucao_modulo desc
    ) = 1
),

estado_e_penas as (
    select
        id_usuario,
        id_unidade,
        max(if(campo = 'mse_status', valor, null)) as mse_status,
        max(if(campo = 'mse_reinfracao', valor, null)) as mse_adolescente_em_reinfracao,
        max(if(campo = 'penas_inicio', valor, null)) as penas_inicio,
        max(if(campo = 'penas_inicio', data_informada, null)) as penas_inicio_dt,
        max(if(campo = 'penas_inicio', data_evolucao, null)) as penas_inicio_evolucao,
        max(if(campo = 'penas_desligamento', valor, null)) as penas_desligamento,
        max(if(campo = 'penas_desligamento', data_informada, null)) as penas_desligamento_dt,
        max(if(campo = 'penas_desligamento', data_evolucao, null)) as penas_desligamento_evolucao
    from ultimos_campos_evolucao
    group by id_usuario, id_unidade
),

-- 4. Episódio PAEFI mais recente compatível com a entrada na família e retorno elegível
-- Episódios PAEFI cadastrados antes de 2026-03-02 vieram sem id_unidade na origem;
-- nesses casos, infere a unidade CREAS pelo operador cadastrante e, em seguida,
-- pelo atendimento/evolução CREAS da família mais próximo da data de cadastro.
unidades_creas as (
    select id_unidade
    from {{ ref('dim_unidades') }}
    where tipo_unidade = 'CREAS'
),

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
        a.data_atendimento as data_evento,
        1 as prioridade
    from {{ ref('int_atendimentos') }} as a
    inner join unidades_creas as u on a.id_unidade = u.id_unidade
    where
        a.id_familia is not null
        and coalesce(a.flag_cancelado, '') != 'S'
    union all
    select
        e.id_familia,
        e.id_unidade,
        date(e.data_evolucao) as data_evento,
        2 as prioridade
    from {{ ref('int_evolucoes') }} as e
    inner join unidades_creas as u on e.id_unidade = u.id_unidade
    where
        e.id_familia is not null
        and e.data_cancelamento is null
),

paefi_sem_unidade as (
    select distinct
        s.id_familia,
        safe_cast(h.data_cadastro as date) as data_cadastro
    from {{ ref('int_servicos_agregados') }} as s
    cross join unnest(s.servicos_historico) as h
    where
        h.nome_servico_socioassistencial = 'PAEFI'
        and h.id_unidade is null
),

paefi_unidade_evento as (
    select
        p.id_familia,
        p.data_cadastro,
        e.id_unidade
    from paefi_sem_unidade as p
    inner join eventos_familia_creas as e
        on p.id_familia = e.id_familia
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
    select
        m.id_usuario,
        f.id_familia,
        coalesce(h.id_unidade, op.id_unidade, ev.id_unidade) as id_unidade,
        safe_cast(h.data_cadastro as date) as paefi_data_inclusao,
        safe_cast(h.data_cancelamento as date) as paefi_data_desligamento
    from {{ ref('int_familias') }} as f
    cross join unnest(f.membros) as m
    inner join {{ ref('dim_usuarios') }} as u on m.id_usuario = u.id_usuario
    inner join {{ ref('int_servicos_agregados') }} as s on f.id_familia = s.id_familia
    cross join unnest(s.servicos_historico) as h
    left join operadores_creas as op
        on h.id_unidade is null and h.id_profissional = op.id_login
    left join paefi_unidade_evento as ev
        on
            h.id_unidade is null
            and op.id_unidade is null
            and f.id_familia = ev.id_familia
            and safe_cast(h.data_cadastro as date) is not distinct from ev.data_cadastro
    where
        h.nome_servico_socioassistencial = 'PAEFI'
        and coalesce(safe_cast(h.data_cancelamento as date) >= safe_cast(m.data_entrada as date), true)
    qualify row_number() over (
        partition by m.id_usuario, coalesce(h.id_unidade, op.id_unidade, ev.id_unidade)
        order by
            m.is_atual desc,
            (h.data_cancelamento is null) desc,
            h.data_cadastro desc nulls last,
            h.data_cancelamento desc nulls last,
            f.id_familia desc
    ) = 1
),

paefi_retorno as (
    select
        f.id_usuario,
        f.id_unidade,
        (
            select string_agg(distinct nullif(trim(c.valor), ''), ', ' order by nullif(trim(c.valor), ''))
            from unnest(f.campos) as c
            where lower(trim(c.label)) = 'motivos do desligamento'
        ) as motivo_desligamento
    from formularios as f
    left join paefi as p
        on f.id_usuario = p.id_usuario and f.id_unidade is not distinct from p.id_unidade
    where
        f.titulo_formulario = 'CREAS - PAEFI - RETORNO - Plano de Acompanhamento Familiar'
        and exists (
            select 1
            from unnest(f.campos) as c
            where
                lower(trim(c.label)) = 'motivos do desligamento'
                and nullif(trim(c.valor), '') is not null
        )
        and (p.id_usuario is null or f.id_familia is null or f.id_familia = p.id_familia)
        and coalesce(coalesce(f.data_ocorrencia, safe_cast(f.data_evolucao as date)) >= p.paefi_data_inclusao, true)
        and coalesce(f.origem_data_ocorrencia != 'formulario' or f.data_ocorrencia <= p.paefi_data_desligamento, true)
    qualify row_number() over (
        partition by f.id_usuario, f.id_unidade
        order by f.data_ocorrencia desc nulls last, f.data_evolucao desc nulls last, f.id_evolucao desc nulls last, f.id_evolucao_modulo desc
    ) = 1
),

-- 5. Consolidação por (cidadão, unidade) e agregação final por cidadão
chaves_unidade as (
    select distinct
        id_usuario,
        id_unidade
    from formularios
    union distinct
    select distinct
        id_usuario,
        id_unidade
    from paefi
),

perfil_por_unidade as (
    select
        c.id_usuario,
        c.id_unidade,
        struct(
            r.mse_data_inclusao,
            r.mse_medida_aplicada,
            ep.mse_status,
            r.mse_tipo_ato_infracional,
            ep.mse_adolescente_em_reinfracao,
            if(coalesce(r.mse_desligamento_dt >= r.mse_inclusao_dt, r.mse_desligamento_evolucao >= r.mse_inclusao_evolucao, true), r.mse_data_desligamento, null) as mse_data_desligamento,
            if(coalesce(r.mse_desligamento_dt >= r.mse_inclusao_dt, r.mse_desligamento_evolucao >= r.mse_inclusao_evolucao, true), r.mse_motivo_desligamento, null) as mse_motivo_desligamento,
            r.peti_data_inclusao,
            if(coalesce(r.peti_desligamento_dt >= r.peti_inclusao_dt, r.peti_desligamento_evolucao >= r.peti_inclusao_evolucao, true), r.peti_data_desligamento, null) as peti_data_desligamento,
            p.paefi_data_inclusao,
            p.paefi_data_desligamento,
            retorno.motivo_desligamento as paefi_motivo_desligamento,
            ep.penas_inicio as penas_alternativas_data_inicio,
            if(coalesce(ep.penas_desligamento_dt >= ep.penas_inicio_dt, ep.penas_desligamento_evolucao >= ep.penas_inicio_evolucao, true), ep.penas_desligamento, null) as penas_alternativas_data_desligamento
        ) as creas
    from chaves_unidade as c
    left join respostas as r
        on c.id_usuario = r.id_usuario and c.id_unidade is not distinct from r.id_unidade
    left join estado_e_penas as ep
        on c.id_usuario = ep.id_usuario and c.id_unidade is not distinct from ep.id_unidade
    left join paefi as p
        on c.id_usuario = p.id_usuario and c.id_unidade is not distinct from p.id_unidade
    left join paefi_retorno as retorno
        on c.id_usuario = retorno.id_usuario and c.id_unidade is not distinct from retorno.id_unidade
),

perfil_por_unidade_preenchido as (
    select
        id_usuario,
        id_unidade,
        creas
    from perfil_por_unidade
    where
        coalesce(
            creas.mse_data_inclusao,
            creas.mse_medida_aplicada,
            creas.mse_status,
            creas.mse_tipo_ato_infracional,
            creas.mse_adolescente_em_reinfracao,
            creas.mse_data_desligamento,
            creas.mse_motivo_desligamento,
            creas.peti_data_inclusao,
            creas.peti_data_desligamento,
            cast(creas.paefi_data_inclusao as string),
            cast(creas.paefi_data_desligamento as string),
            creas.paefi_motivo_desligamento,
            creas.penas_alternativas_data_inicio,
            creas.penas_alternativas_data_desligamento
        ) is not null
),

registros_por_usuario as (
    select
        id_usuario,
        array_agg(struct(id_unidade, creas) order by id_unidade) as registros
    from perfil_por_unidade_preenchido
    group by id_usuario
),

historico_por_usuario as (
    select
        id_usuario,
        array_agg(registro order by data_evolucao, id_evolucao_modulo, titulo_formulario) as historico
    from formularios
    group by id_usuario
)

select
    cast(coalesce(r.id_usuario, h.id_usuario) as string) as id_usuario,
    coalesce(r.registros, []) as registros,
    struct(
        coalesce(r.id_usuario, h.id_usuario) as id_usuario,
        coalesce(h.historico, []) as historico
    ) as perfil_geral
from registros_por_usuario as r
full outer join historico_por_usuario as h
    on r.id_usuario = h.id_usuario
