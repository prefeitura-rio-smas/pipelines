-- Camada Intermediate: Entidade Usuários (core)
-- Grão: 1 linha por usuário (id_usuario / seqpac).
-- Absorve os raws de cadastro (raw_usuarios, raw_usuarios_detalhes,
-- raw_usuarios_saude_mental, raw_origens, raw_usuarios_informacoes_medicas),
-- o catálogo de drogas vinculadas aos usuários (raw_usuarios_drogas) e os 4
-- agregados ephemeral
-- (int_usuarios_violacoes, int_deficiencias_agregadas, int_beneficios_agregados,
-- int_usuarios_projetos_sociais). Concentra a lógica de negócio (JOINs,
-- arrays via STRUCT e mapeamentos map_coluna_*).
-- A dim_usuarios (mart) consome esta int e adiciona apenas a surrogate key.
-- Direção de dependência: int_usuarios_violacoes -> int_usuarios (nunca o
-- inverso, para não fechar ciclo via int_evolucoes).
with base as (
    select * from {{ ref('raw_usuarios') }}
),

detalhes as (
    select * from {{ ref('raw_usuarios_detalhes') }}
),

saude_mental as (
    select * from {{ ref('raw_usuarios_saude_mental') }}
),

origens as (
    select * from {{ ref('raw_origens') }}
),

violacoes as (
    select * from {{ ref('int_usuarios_violacoes') }}
),

deficiencias as (
    select * from {{ ref('int_deficiencias_agregadas') }}
),

beneficios as (
    select * from {{ ref('int_beneficios_agregados') }}
),

projetos as (
    select * from {{ ref('int_usuarios_projetos_sociais') }}
),

drogas_por_usuario as (
    select
        id_usuario,
        array_agg(struct(descricao, categoria) order by descricao, categoria) as drogas
    from (
        select
            id_usuario,
            trim(descricao_droga) as descricao,
            coalesce(nullif(trim(categoria_droga), ''), 'Não informado') as categoria
        from {{ ref('raw_usuarios_drogas') }}
        group by id_usuario, descricao, categoria
    ) as itens
    where descricao != ''
    group by id_usuario
),

informacoes_medicas as (
    select
        m.id_usuario,
        case upper(trim(cast(m.flag_uso_substancias_psicoativas as string)))
            when 'S' then 'Sim'
            when 'N' then 'Não'
        end as flag_uso_substancias_psicoativas
    from {{ ref('raw_usuarios_informacoes_medicas') }} as m
    where m.id_usuario is not null
    qualify row_number() over (
        partition by m.id_usuario
        order by
            m.data_cadastro desc nulls last,
            m.data_informacao_comorbidades desc nulls last,
            m.id_unidade_cadastro desc nulls last,
            m.flag_uso_substancias_psicoativas desc nulls last,
            m.flag_possui_comorbidade desc nulls last
    ) = 1
),

atividades_trabalho as (
    with itens as (
        select
            d.id_paciente,
            coalesce(
                {{ map_coluna_atividade_trabalho('trim(codigo)') }},
                concat('Atividade não mapeada (código ', trim(codigo), ')')
            ) as descricao
        from {{ ref('raw_usuarios_detalhes') }} as d,
            unnest(split(coalesce(d.tipos_atividade_trabalho, ''), ',')) as codigo
        where nullif(trim(codigo), '') is not null
    )

    select
        id_paciente,
        string_agg(distinct descricao, ', ' order by descricao) as tipo_atividade_remunerada
    from itens
    group by id_paciente
),

final as (
    select
        base.id_paciente as id_usuario,
        base.nome,
        base.nome_social,
        base.nome_mae as filiacao_mae,
        {{ map_coluna_nacionalidade('base.nacionalidade') }} as nacionalidade,
        {{ map_coluna_cond_estrangeiro('base.condicao_estrangeira') }} as condicao_estrangeira,
        base.pais_origem,
        base.cpf,
        base.data_nascimento,
        base.sexo,
        {{ map_coluna_raca('base.raca_cor') }} as raca_cor,
        {{ map_coluna_genero('base.genero') }} as genero,
        base.bairro,
        trim(regexp_replace(base.logradouro, r'[,\s;]+', ' ')) as logradouro,
        trim(regexp_replace(base.numero_endereco, r'[,\s;]+', ' ')) as numero_endereco,
        trim(regexp_replace(base.complemento_endereco, r'[,\s;]+', ' ')) as complemento_endereco,
        trim(regexp_replace(base.ponto_referencia, r'[,\s;]+', ' ')) as ponto_referencia,
        base.prontuario_papel as prontuario,
        det.flag_cadunico,
        det.violacao_direito as violacao_direito_bruto,
        det.pontuacao,
        det.grau_dependencia,
        det.nome_apoiador,
        det.numero_processo_decisao_apoiada,
        det.renda_ativa,
        ativ.tipo_atividade_remunerada,
        case
            when det.renda_ativa != 0 then 'Sim'
            else 'Não'
        end as atvd_remunerada,
        {{ map_coluna_decisao_apoiada('det.numero_processo_decisao_apoiada') }} as flag_decisao_apoiada,
        {{ map_coluna_saude_mental('det.flag_saude_mental_comprometida') }} as flag_saude_mental_comprometida,
        {{ map_coluna_tipo_motiv_acolhimento('det.id_motivo_acolhimento') }} as motivo_acolhimento,
        {{ map_coluna_orientacao_sexual('det.orientacao_sexual') }} as orientacao_sexual,
        {{ map_coluna_vinculo_trabalhista('det.vinculo_trabalhista') }} as vinculo_trabalhista,
        sm.flag_trabalha,
        sm.profissao,
        sm.flag_frequenta_escola,
        {{ map_coluna_escolaridade('sm.escolaridade') }} as escolaridade_indice,
        sm.flag_recebe_beneficio,
        sm.tipo_beneficio,
        sm.flag_curatela,
        {{ map_coluna_tipo_curatela('sm.tipo_curatela') }} as tipo_curatela,
        sm.flag_deficiencia,
        sm.tipo_deficiencia,
        sm.flag_situacao_rua,
        sm.codigo_origem,
        ori.descricao_origem as origem_demanda,
        -- Enriquecimento com Structs e Flags
        if(v.id_usuario is not null, 'Sim', 'Não') as flag_possui_violacao_direito,
        v.violacoes,
        d.deficiencia,
        b.beneficio,
        proj.projetos_sociais,
        base.id_unidade_referencia,
        base.id_login_cadastro,
        base.uf_nascimento,
        base.cidade_nascimento,
        sm.serie_escolar,
        safe_cast(det.data_cadunico as date) as data_cadunico_informada
    from base as base
    left join detalhes as det on base.id_paciente = det.id_paciente
    left join atividades_trabalho as ativ on base.id_paciente = ativ.id_paciente
    left join saude_mental as sm on base.id_paciente = sm.id_paciente
    left join origens as ori on sm.codigo_origem = ori.id_origem
    left join violacoes as v on base.id_paciente = v.id_usuario
    left join deficiencias as d on base.id_paciente = d.id_usuario
    left join beneficios as b on base.id_paciente = b.id_usuario
    left join projetos as proj on base.id_paciente = proj.id_usuario
    where upper(trim(base.nome)) not like 'TESTE%'
)

select
    final.*,
    {{ idade_faixa("case when safe_cast(data_nascimento as date) <= current_date('America/Sao_Paulo') then " ~ calc_idade('safe_cast(data_nascimento as date)', "current_date('America/Sao_Paulo')") ~ " end") }} as idade_faixa,
    coalesce(drogas_por_usuario.drogas, []) as drogas,
    coalesce(
        informacoes_medicas.flag_uso_substancias_psicoativas,
        if(array_length(coalesce(drogas_por_usuario.drogas, [])) > 0, 'Sim', null)
    ) as flag_uso_substancias_psicoativas
from final
left join drogas_por_usuario on final.id_usuario = drogas_por_usuario.id_usuario
left join informacoes_medicas on final.id_usuario = informacoes_medicas.id_usuario
