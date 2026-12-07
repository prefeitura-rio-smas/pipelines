{% macro normalizar_profissional_atendimento(coluna) -%}
    safe_cast(trim(cast({{ coluna }} as string)) as int64)
{%- endmacro %}

{% macro selecionar_participacoes_atendimento(relacao, campos_comuns=none, campos_internos=none) %}
    {% set campos_comuns = campos_comuns if campos_comuns is not none else [
        'modulo', 'cas', 'tipo_unidade', 'unidade_atendimento', 'email_unidade', 'email_cas',
        'seq_atendimento', 'data_de_atendimento', 'hora_de_atendimento_original', 'hora_de_atendimento',
        'id_usuario', 'id_familia', 'nome_usuario', 'documentacao', 'numero_documento',
        'endereco', 'endereco_numero', 'endereco_complemento', 'bairro', 'referencia_ou_comunidade',
        'nome_atendimento_original', 'data_nascimento', 'idade', 'raca_cor', 'sexo',
        'profissional_id', 'profissional', 'profissional_cbo_original', 'profissional_cbo',
        'cadastrante', 'data_cadastro_atendimento', 'tipo_atendimento', 'nome_atendimento',
        'idade_faixa', 'id_atendimento', 'email'
    ] %}
    {% set campos_internos = campos_internos if campos_internos is not none else [
        '_id_unidade', '_id_tipo_atendimento', '_flag_cancelado'
    ] %}
    {% set desempate_comum = 'to_json_string(struct(a.' ~ campos_comuns | join(', a.') ~ ')) asc' %}
    {% set ordem_interna = [] %}
    {% if campos_internos %}
        {% set ordem_interna = ['to_json_string(struct(a.' ~ campos_internos | join(', a.') ~ ')) asc'] %}
    {% endif %}
    {% set prioridade_tipo = [] %}
    {% if 'tipo_atendimento' in campos_comuns %}
        {% set prioridade_tipo = [
            "case a.tipo_atendimento when 'Atendimento Recepção' then 1 when 'Outros Atendimentos' then 2 else 3 end asc"
        ] %}
    {% endif %}
    {% set ordem = [
        'a.data_cadastro_atendimento asc nulls first',
        'a.seq_atendimento asc',
        'a.modulo asc'
    ] + prioridade_tipo + [
        desempate_comum
    ] %}
    select
        a.*,
        -- Cópias idênticas podem liderar o primeiro ranking. O segundo mantém só uma.
        rank() over (
            partition by id_atendimento
            order by
                {{ ordem | join(",\n                ") }}
        ) as cbo_unico_rank,
        row_number() over (
            partition by
                profissional_id, hora_de_atendimento, data_de_atendimento,
                nome_atendimento_original, id_usuario, unidade_atendimento
            order by
                {{ (ordem + ordem_interna) | join(",\n                ") }}
        ) as atendimento_unico_rank
    from {{ relacao }} as a
    qualify cbo_unico_rank = 1 and atendimento_unico_rank = 1
{% endmacro %}

{% macro selecionar_atendimentos_prontuario() %}
with base_atendimentos as (
    select
        b.id_atendimento,
        b.modulo,
        b.data_atendimento,
        safe_cast(b.hora_atendimento as int64) as hora_atendimento,
        b.id_tipo_atendimento,
        b.tipo_atendimento_descricao,
        b.id_profissional,
        b.id_usuario,
        b.id_unidade,
        b.data_cadastro_atendimento,
        b.flag_cancelado,
        b.cadastrante,
        coalesce(b.id_familia, f.id_familia) as id_familia
    from {{ ref('int_atendimentos') }} as b
    left join {{ ref('raw_membros_familia') }} as f
        on
            b.modulo = 'u'
            and b.id_usuario = f.id_paciente
    where
        b.modulo = 'f'
        or f.data_saida is null
),

enriquecidos as (
    select  -- noqa: ST06
        b.modulo,
        e.cas,
        case
            when e.nome_unidade like 'ALBERGUE%' then 'ALBERGUE'
            when e.nome_unidade like 'CRAF%' then 'CENTRAL DE RECEPÇÃO'
            when e.nome_unidade like 'CRAS%' then 'CRAS'
            when e.nome_unidade like 'CREAS%' then 'CREAS'
            when e.nome_unidade like 'CRI%' then 'CENTRAL DE RECEPÇÃO'
            when e.nome_unidade like 'REPÚBLICA%' then 'REPÚBLICA'
            when e.nome_unidade like 'URS%' then 'URS'
            when e.nome_unidade like 'CENTRO POP%' then 'CENTRO POP'
            when e.nome_unidade like 'ESCRITÓRIO%' then 'ESCRITÓRIO SOCIAL'
            when e.nome_unidade like 'LARES%' then 'LARES CARIOCAS'
            else 'UNIDADE CONVENIADA'
        end as tipo_unidade,
        e.nome_unidade as unidade_atendimento,
        e.email_unidade,
        coalesce({{ email_cas('e.cas') }}, 'gdados.smas@prefeitura.rio') as email_cas,
        b.id_atendimento as seq_atendimento,
        b.data_atendimento as data_de_atendimento,
        b.hora_atendimento as hora_de_atendimento_original,
        format('%02d:%02d', div(b.hora_atendimento, 100), mod(b.hora_atendimento, 100)) as hora_de_atendimento,
        b.id_usuario,
        b.id_familia,
        p.nome as nome_usuario,
        case when p.cpf is null or p.cpf = '' then 'CPF não informado' else 'CPF informado' end as documentacao,
        case
            when p.cpf is null or p.cpf = ''
                then null
            else
                concat(
                    substring(lpad(p.cpf, 11, '0'), 1, 3), '.',
                    substring(lpad(p.cpf, 11, '0'), 4, 3), '.',
                    substring(lpad(p.cpf, 11, '0'), 7, 3), '-',
                    substring(lpad(p.cpf, 11, '0'), 10, 2)
                )
        end as numero_documento,
        trim(regexp_replace(p.logradouro, r'[,\s;]+', ' ')) as endereco,
        trim(regexp_replace(p.numero_endereco, r'[,\s;]+', ' ')) as endereco_numero,
        trim(regexp_replace(p.complemento_endereco, r'[,\s;]+', ' ')) as endereco_complemento,
        case
            when p.bairro = '' then 'NAO INFORMADO'
            else p.bairro
        end as bairro,
        trim(regexp_replace(p.ponto_referencia, r'[,\s;]+', ' ')) as referencia_ou_comunidade,
        b.tipo_atendimento_descricao as nome_atendimento_original,
        p.data_nascimento,
        {{ calc_idade('p.data_nascimento', "current_date('America/Sao_Paulo')") }} as idade,
        case
            when p.raca_cor = '01' then 'Branca'
            when p.raca_cor = '02' then 'Preta'
            when p.raca_cor = '03' then 'Parda'
            when p.raca_cor = '04' then 'Amarela'
            when p.raca_cor = '05' then 'Indigena'
            else 'Nao informado'
        end as raca_cor,
        p.sexo,
        q.id_profissional as profissional_id,
        case
            when trim(upper(q.nome)) in ('ATENDIMENTO RECEPÇÃO', 'ATENDIMENTO BUSCA ATIVA', 'ATENDIMENTO ENTREVISTADOR SOCIAL')
                then b.cadastrante
            else trim(upper(q.nome))
        end as profissional,
        cb.descricao as profissional_cbo_original,
        case
            when cb.descricao like 'Articulador Comunitário%' then 'Articulador Comunitário'
            when cb.descricao like 'Assistente administrativo%' then 'Assistente administrativo'
            when cb.descricao like 'Assistente Social%' then 'Assistente social'
            when cb.descricao like 'Assistente social%' then 'Assistente social'
            when cb.descricao like 'Educador social%' then 'Educador social'
            when cb.descricao like 'Entrevistador Social%' then 'Entrevistador social'
            when cb.descricao like 'Pedagogo%' then 'Pedagogo'
            when cb.descricao like 'Psicólogo%' then 'Psicólogo'
            when cb.descricao like 'Recepcionista%' then 'Recepcionista'
            else cb.descricao
        end as profissional_cbo,
        b.cadastrante,
        b.data_cadastro_atendimento,
        b.id_unidade as _id_unidade,
        b.id_tipo_atendimento as _id_tipo_atendimento,
        b.flag_cancelado as _flag_cancelado
    from base_atendimentos as b
    inner join {{ ref('raw_usuarios') }} as p on b.id_usuario = p.id_paciente
    left join {{ ref('raw_unidades') }} as e on b.id_unidade = e.id_unidade
    left join {{ ref('raw_profissionais') }} as q on b.id_profissional = q.id_profissional
    left join {{ ref('raw_profissionais_ocupacoes') }} as v on q.id_profissional = v.id_profissional
    left join {{ ref('raw_cbo') }} as cb on v.codigo_cbo = cb.codigo_cbo
    where
        b.cadastrante is not null
        and p.nome not like '%TESTE%'
        and e.nome_unidade not like '%TESTE%'
),

classificados as (
    select
        a.*,
        case
            when a.nome_atendimento_original like '%Recepção%' then 'Atendimento Recepção'
            when a.profissional = 'ATENDIMENTO RECEPÇÃO' then 'Atendimento Recepção'
            when
                a.profissional_cbo in ('Administrador', 'Articulador Comunitário', 'Assistente administrativo', 'Educador social', 'Orientador social', 'Recepcionista')
                and a.nome_atendimento_original like '%CadÚnico%'
                then 'Atendimento Recepção'
            when a.profissional_cbo in ('Advogado', 'Assistente social', 'Pedagogo', 'Psicólogo') then 'Atendimento Técnico'
            else 'Outros Atendimentos'
        end as tipo_atendimento,
        case
            when
                a.profissional_cbo in ('Administrador', 'Articulador Comunitário', 'Assistente administrativo', 'Educador social', 'Orientador social', 'Recepcionista')
                and a.tipo_unidade = 'CRAS'
                and a.nome_atendimento_original like '%CadÚnico%'
                then 'CRAS - Recepção - Ação CadÚnico'
            when
                a.profissional_cbo in ('Administrador', 'Articulador Comunitário', 'Assistente administrativo', 'Educador social', 'Orientador social', 'Recepcionista')
                and a.tipo_unidade = 'CREAS'
                and a.nome_atendimento_original like '%CadÚnico%'
                then 'CREAS - Recepção - Ação CadÚnico'
            else a.nome_atendimento_original
        end as nome_atendimento,
        case
            when a.idade < 18 then 'Até 17 anos'
            when a.idade >= 18 and a.idade < 30 then 'De 18 a 29 anos'
            when a.idade >= 30 and a.idade < 45 then 'De 30 a 44 anos'
            when a.idade >= 45 and a.idade < 60 then 'De 45 a 59 anos'
            when a.idade >= 60 and a.idade < 75 then 'De 60 a 74 anos'
            when a.idade >= 75 then 'Mais de 75 anos'
            else 'Não Informado'
        end as idade_faixa,
        concat(a.seq_atendimento, '-', a.profissional_id) as id_atendimento,
        concat(a.email_cas, ',', a.email_unidade, ',', z.email) as email
    from enriquecidos as a
    left join {{ ref('raw_sheets_filtro_email_prontuario') }} as z on a.unidade_atendimento = z.unidade_atendimento
),

-- Seleção de projetos ativos no cadastro familiar, inclusive para atendimentos antigos.
projetos_ativos as (
    select
        id_familia,
        coalesce(
            {{ map_nome_projeto_social('id_projeto_social') }},
            format('Projeto não mapeado (ID %d)', id_projeto_social)
        ) as nome_projeto
    from {{ ref('raw_familias_projetos_sociais') }}
    where indicador_ativo = 'S' and data_cancelamento is null
),

projetos_por_familia as (
    select
        id_familia,
        string_agg(distinct nome_projeto, ', ' order by nome_projeto) as projetos_sociais
    from projetos_ativos
    group by id_familia
),

candidatos as (
    select
        a.*,
        p.projetos_sociais
    from classificados as a
    left join projetos_por_familia as p on a.id_familia = p.id_familia
),

classificacao as (
    {{ selecionar_participacoes_atendimento('candidatos') }}
)

select
    modulo,
    cas,
    tipo_unidade,
    unidade_atendimento,
    email_unidade,
    email_cas,
    seq_atendimento,
    data_de_atendimento,
    hora_de_atendimento,
    id_usuario,
    id_familia,
    nome_atendimento_original,
    profissional_id,
    profissional,
    profissional_cbo_original,
    profissional_cbo,
    cadastrante,
    data_cadastro_atendimento,
    tipo_atendimento,
    nome_atendimento,
    id_atendimento,
    email,
    projetos_sociais,
    _id_tipo_atendimento,
    _flag_cancelado,
    _id_unidade
from classificacao
{% endmacro %}

{% macro agrupar_atendimentos() %}
with linhas_preparadas as (
    with participacoes_selecionadas as (
        {{ selecionar_atendimentos_prontuario() }}
    ),

    cbos as (
        select
            p.id_profissional,
            c.descricao,
            if(count(distinct p.codigo_cbo) = 1, max(p.codigo_cbo), null) as codigo_cbo
        from {{ ref('raw_profissionais_ocupacoes') }} as p
        inner join {{ ref('raw_cbo') }} as c on p.codigo_cbo = c.codigo_cbo
        group by p.id_profissional, c.descricao
    )

    select
        b.modulo,
        b.cas,
        b.tipo_unidade,
        b.unidade_atendimento,
        b.email_unidade,
        b.email_cas,
        b.seq_atendimento,
        b.data_de_atendimento,
        b.hora_de_atendimento,
        b.id_usuario,
        b.id_familia,
        b.nome_atendimento_original,
        b.profissional_id,
        b.profissional,
        b.profissional_cbo_original,
        b.profissional_cbo,
        b.cadastrante,
        b.data_cadastro_atendimento,
        b.tipo_atendimento,
        b.nome_atendimento,
        b.id_atendimento,
        b.email,
        b.projetos_sociais,
        b._id_unidade,
        b._id_tipo_atendimento,
        b._flag_cancelado,
        c.codigo_cbo as _codigo_cbo
    from participacoes_selecionadas as b
    left join cbos as c on b.profissional_id = c.id_profissional and b.profissional_cbo_original = c.descricao

),

eventos as (
    select  -- noqa: ST06
        id_usuario,
        seq_atendimento as id_atendimento,
        _id_unidade as id_unidade,
        unidade_atendimento as nome_unidade,
        _id_tipo_atendimento as id_tipo_atendimento,
        nome_atendimento_original as tipo_atendimento_descricao,
        data_de_atendimento as data_atendimento,
        hora_de_atendimento as hora_atendimento,
        _flag_cancelado as flag_cancelado,
        cas,
        email_unidade,
        email_cas,
        email,
        tipo_unidade,
        if(tipo_unidade in ('CRAS', 'CREAS', 'CENTRO POP') and unidade_atendimento != 'Negado', 'Sim', 'Não') as elegivel_indicador,
        cadastrante,
        data_cadastro_atendimento,
        concat(cast(seq_atendimento as string), modulo) as id_atendimento_modulo,
        case modulo when 'u' then 'usuario' when 'f' then 'familia' end as origem_modulo,
        case tipo_unidade
            when 'CRAS' then 'cras' when 'CREAS' then 'creas'
            when 'CENTRO POP' then 'centro_pop' else 'outros'
        end as tipo_servico,
        coalesce(string_agg(distinct cast(id_familia as string), ', ' order by cast(id_familia as string)), '') as id_familia,
        max(projetos_sociais) as projetos_sociais_familia,
        case
            when countif(tipo_atendimento = 'Atendimento Recepção') > 0 then 'Atendimento Recepção'
            when countif(tipo_atendimento = 'Atendimento Técnico') > 0 then 'Atendimento Técnico'
            else 'Outros Atendimentos'
        end as classificacao_atendimento,
        array_agg(struct(
            profissional_id as id_profissional,
            profissional as nome_profissional,
            array(
                select cast(codigo as string)
                from unnest([_codigo_cbo]) as codigo
                where codigo is not null
            ) as codigos_cbo,
            array(
                select descricao
                from unnest([profissional_cbo_original]) as descricao
                where descricao is not null
            ) as descricoes_cbo,
            cast(_codigo_cbo as string) as cbo_principal_codigo,
            profissional_cbo_original as cbo_principal_descricao,
            profissional_cbo,
            tipo_atendimento as classificacao_atendimento,
            nome_atendimento,
            id_familia as id_familia_referencia,
            id_atendimento as id_atendimento_legado
        ) order by profissional_id, id_atendimento) as profissionais,
        if(
            count(distinct nullif(trim(cast(profissional_id as string)), '')) >= 2,
            'Sim',
            'Não'
        ) as atendimento_compartilhado
    from linhas_preparadas
    group by
        id_usuario, id_atendimento_modulo, id_atendimento, origem_modulo,
        id_unidade, nome_unidade, tipo_servico, id_tipo_atendimento,
        tipo_atendimento_descricao, data_atendimento, hora_atendimento, flag_cancelado,
        cas, email_unidade, email_cas, email, cadastrante, data_cadastro_atendimento, tipo_unidade
)

select
    id_usuario,
    array_agg((select as struct e.* except (id_usuario)) order by data_atendimento, hora_atendimento, id_atendimento_modulo) as atendimentos
from eventos as e
group by id_usuario
{% endmacro %}
