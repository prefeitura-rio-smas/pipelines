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

-- 2. Último formulário de cada tipo por cidadão e unidade para as respostas MSE e PETI
ultimos_formularios as (
    select
        id_usuario,
        id_unidade,
        titulo_formulario,
        campos
    from formularios
    qualify row_number() over (
        partition by id_usuario, id_unidade, titulo_formulario
        order by
            data_ocorrencia desc nulls last,
            data_evolucao desc nulls last,
            id_evolucao desc nulls last,
            id_evolucao_modulo desc
    ) = 1
),

campos_unicos as (
    select distinct
        f.id_usuario,
        f.id_unidade,
        f.titulo_formulario,
        lower(trim(c.label)) as rotulo,
        nullif(trim(c.valor), '') as valor
    from ultimos_formularios as f
    left join unnest(f.campos) as c
),

respostas as (
    select
        id_usuario,
        id_unidade,
        string_agg(if(titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and rotulo = 'data de inclusão no mse', valor, null), ', ' order by valor) as mse_data_inclusao,
        string_agg(if(titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and rotulo = 'medida aplicada', valor, null), ', ' order by valor) as mse_medida_aplicada,
        string_agg(if(titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and rotulo = 'em caso de cumprimento de mse, qual o status?', valor, null), ', ' order by valor) as mse_status,
        string_agg(if(titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and rotulo = 'tipo de ato infracional', valor, null), ', ' order by valor) as mse_tipo_ato_infracional,
        string_agg(if(titulo_formulario = 'CREAS - MSE - Medidas Socioeducativas' and rotulo = 'adolescente em reinfração?', valor, null), ', ' order by valor) as mse_adolescente_em_reinfracao,
        string_agg(if(titulo_formulario = 'CREAS - MSE - RETORNO' and rotulo = 'data do desligamento', valor, null), ', ' order by valor) as mse_data_desligamento,
        string_agg(if(titulo_formulario = 'CREAS - MSE - RETORNO' and rotulo = 'motivo do desligamento', valor, null), ', ' order by valor) as mse_motivo_desligamento,
        string_agg(if(titulo_formulario = 'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil' and rotulo = 'data da inclusão no peti', valor, null), ', ' order by valor) as peti_data_inclusao,
        string_agg(if(titulo_formulario = 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil' and rotulo = 'data do desligamento do peti', valor, null), ', ' order by valor) as peti_data_desligamento
    from campos_unicos
    group by id_usuario, id_unidade
),

-- 2b. Penas e Medidas Alternativas: resolve início e desligamento por último preenchimento
-- para evitar perda quando o desligamento é lançado em evolução posterior sem repetir a data de início.
-- A sequência é validada pelas datas informadas nos formulários, não pela data de registro da evolução.
penas_alternativas_ultimos as (
    select
        f.id_usuario,
        f.id_unidade,
        f.data_evolucao,
        f.data_ocorrencia,
        f.id_evolucao,
        f.id_evolucao_modulo,
        lower(trim(c.label)) as rotulo,
        string_agg(distinct nullif(trim(c.valor), ''), ', ' order by nullif(trim(c.valor), '')) as valor,
        min({{ data_ocorrencia_parse('c.valor') }}) as data_informada
    from formularios as f
    cross join unnest(f.campos) as c
    where
        f.titulo_formulario = 'CREAS - Penas e Medidas Alternativas'
        and lower(trim(c.label)) in (
            'data de início da prestação de serviços',
            'data do desligamento'
        )
        and nullif(trim(c.valor), '') is not null
    group by
        f.id_usuario,
        f.id_unidade,
        rotulo,
        f.data_evolucao,
        f.data_ocorrencia,
        f.id_evolucao,
        f.id_evolucao_modulo
    qualify row_number() over (
        partition by f.id_usuario, f.id_unidade, rotulo
        order by
            f.data_evolucao desc nulls last,
            f.data_ocorrencia desc nulls last,
            f.id_evolucao desc nulls last,
            f.id_evolucao_modulo desc
    ) = 1
),

penas_alternativas as (
    select
        id_usuario,
        id_unidade,
        max(if(rotulo = 'data de início da prestação de serviços', valor, null)) as penas_alternativas_data_inicio,
        max(if(rotulo = 'data de início da prestação de serviços', data_informada, null)) as inicio_data_informada,
        max(if(rotulo = 'data do desligamento', valor, null)) as penas_alternativas_data_desligamento,
        max(if(rotulo = 'data do desligamento', data_informada, null)) as desligamento_data_informada
    from penas_alternativas_ultimos
    group by id_usuario, id_unidade
),

-- 3. Serviço PAEFI mais recente por (cidadão, unidade)
paefi as (
    select
        m.id_usuario,
        h.id_unidade,
        f.id_familia,
        safe_cast(h.data_cadastro as date) as paefi_data_inclusao,
        safe_cast(h.data_cancelamento as date) as paefi_data_desligamento
    from {{ ref('int_familias') }} as f
    cross join unnest(f.membros) as m
    inner join {{ ref('dim_usuarios') }} as u on m.id_usuario = u.id_usuario
    inner join {{ ref('int_servicos_agregados') }} as s on f.id_familia = s.id_familia
    cross join unnest(s.servicos_historico) as h
    where
        h.nome_servico_socioassistencial = 'PAEFI'
        -- O episódio só vale para quem estava na família durante ele: descarta episódios
        -- encerrados antes da entrada do membro (membros aqui são os vínculos sem saída).
        and (
            h.data_cancelamento is null
            or m.data_entrada is null
            or safe_cast(h.data_cancelamento as date) >= safe_cast(m.data_entrada as date)
        )
    qualify row_number() over (
        partition by m.id_usuario, h.id_unidade
        order by
            m.is_atual desc,
            h.data_cadastro desc nulls last,
            (h.data_cancelamento is null) desc,
            h.data_cancelamento desc nulls last,
            f.id_familia desc
    ) = 1
),

-- O retorno deve ser elegível para o episódio antes de entrar no desempate.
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
        and (p.id_usuario is null or f.id_familia is null or f.id_familia = p.id_familia)
        and coalesce(coalesce(f.data_ocorrencia, safe_cast(f.data_evolucao as date)) >= p.paefi_data_inclusao, true)
        -- A evolução sem data informada pode ser lançada depois do desligamento.
        and coalesce(f.origem_data_ocorrencia != 'formulario' or f.data_ocorrencia <= p.paefi_data_desligamento, true)
    qualify row_number() over (
        partition by f.id_usuario, f.id_unidade
        order by
            f.data_ocorrencia desc nulls last,
            f.data_evolucao desc nulls last,
            f.id_evolucao desc nulls last,
            f.id_evolucao_modulo desc
    ) = 1
),

-- 4. Perfil consolidado por (cidadão, unidade) e agregação final por cidadão
perfil_por_unidade as (
    select
        coalesce(r.id_usuario, p.id_usuario) as id_usuario,
        coalesce(r.id_unidade, p.id_unidade) as id_unidade,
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
            p.paefi_data_inclusao,
            p.paefi_data_desligamento,
            retorno.motivo_desligamento as paefi_motivo_desligamento,
            pa.penas_alternativas_data_inicio,
            if(
                pa.inicio_data_informada is null
                or pa.desligamento_data_informada is null
                or pa.desligamento_data_informada >= pa.inicio_data_informada,
                pa.penas_alternativas_data_desligamento,
                null
            ) as penas_alternativas_data_desligamento
        ) as creas
    from respostas as r
    left join paefi_retorno as retorno
        on r.id_usuario = retorno.id_usuario and r.id_unidade is not distinct from retorno.id_unidade
    left join penas_alternativas as pa
        on
            r.id_usuario = pa.id_usuario
            and coalesce(r.id_unidade, -1) = coalesce(pa.id_unidade, -1)
    full outer join paefi as p
        on
            r.id_usuario = p.id_usuario
            and coalesce(r.id_unidade, -1) = coalesce(p.id_unidade, -1)
),

historico_por_usuario as (
    select
        id_usuario,
        array_agg(registro order by data_evolucao, id_evolucao_modulo) as historico
    from formularios
    group by id_usuario
),

registros_por_usuario as (
    select
        id_usuario,
        array_agg(struct(id_unidade, creas) order by id_unidade) as registros
    from perfil_por_unidade
    group by id_usuario
)

select
    r.registros,
    cast(r.id_usuario as string) as id_usuario,
    struct(
        r.id_usuario,
        coalesce(h.historico, []) as historico
    ) as perfil_geral
from registros_por_usuario as r
left join historico_por_usuario as h on r.id_usuario = h.id_usuario
