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
        f.data_evolucao,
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

-- 2. Último formulário de cada tipo por (cidadão, unidade) e pivot das 12 respostas
ultimos_formularios as (
    select
        id_usuario,
        id_unidade,
        titulo_formulario,
        data_ocorrencia,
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
        f.data_ocorrencia,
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
        string_agg(if(titulo_formulario = 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil' and rotulo = 'data do desligamento do peti', valor, null), ', ' order by valor) as peti_data_desligamento,
        string_agg(if(titulo_formulario = 'CREAS - PAEFI - RETORNO - Plano de Acompanhamento Familiar' and rotulo = 'motivos do desligamento', valor, null), ', ' order by valor) as paefi_motivo_desligamento,
        max(if(titulo_formulario = 'CREAS - PAEFI - RETORNO - Plano de Acompanhamento Familiar', data_ocorrencia, null)) as paefi_retorno_data_ocorrencia,
        string_agg(if(titulo_formulario = 'CREAS - Penas e Medidas Alternativas' and rotulo = 'data de início da prestação de serviços', valor, null), ', ' order by valor) as penas_alternativas_data_inicio,
        string_agg(if(titulo_formulario = 'CREAS - Penas e Medidas Alternativas' and rotulo = 'data do desligamento', valor, null), ', ' order by valor) as penas_alternativas_data_desligamento
    from campos_unicos
    group by id_usuario, id_unidade
),

-- 3. Serviço PAEFI mais recente por (cidadão, unidade)
paefi as (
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
            h.data_cadastro desc nulls last,
            (h.data_cancelamento is null) desc,
            h.data_cancelamento desc nulls last,
            f.id_familia desc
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
            if(
                p.paefi_data_inclusao is null
                or r.paefi_retorno_data_ocorrencia >= p.paefi_data_inclusao,
                r.paefi_motivo_desligamento,
                null
            ) as paefi_motivo_desligamento,
            r.penas_alternativas_data_inicio,
            r.penas_alternativas_data_desligamento
        ) as creas
    from respostas as r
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
