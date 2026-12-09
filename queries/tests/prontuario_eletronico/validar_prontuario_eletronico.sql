{{ config(tags=['planilha_unificada']) }}
-- depends_on: {{ ref('int_resumo') }}
-- depends_on: {{ ref('prontuario_eletronico') }}

{% set campos_ranking = [
    'seq_atendimento', 'modulo', 'data_cadastro_atendimento', 'id_usuario',
    'id_familia', 'profissional_cbo', 'email'
] %}

with
-- 1. Isolamento de unidades nas listas aninhadas e no ciclo selecionado
inconsistencias_unidades as (
    {% for lista in ['projetos_sociais', 'atendimentos.registros', 'evolucoes.registros', 'centro_pop.registros', 'centro_pop.historico_mensal', 'creas.registros'] %}
        select
            'unidade_inconsistente_{{ lista }}' as tipo_validacao,
            cast(p.usuario.id_usuario as string) as identificador,
            concat(
                'id_unidade_linha=', coalesce(p.id_unidade, ''),
                ' vs id_unidade_registro=', coalesce(cast(r.id_unidade as string), '')
            ) as motivo
        from {{ ref('prontuario_eletronico') }} as p, unnest(p.{{ lista }}) as r
        where p.id_unidade != coalesce(cast(r.id_unidade as string), '')
        union all
    {% endfor %}
    select
        'unidade_inconsistente_alta_complexidade' as tipo_validacao,
        p.id_usuario_unidade as identificador,
        concat(
            'id_unidade_linha=', p.id_unidade,
            ' vs id_unidade_ciclo=', coalesce(cast(p.alta_complexidade.id_unidade as string), '')
        ) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    where
        p.alta_complexidade.id_ciclo is not null
        and p.id_unidade != coalesce(cast(p.alta_complexidade.id_unidade as string), '')
),

-- 2. Coerência de contadores e arrays no histórico mensal Centro POP
inconsistencias_historico_mensal as (
    select
        'historico_mensal_contagem' as tipo_validacao,
        concat(cast(id_usuario as string), '-', coalesce(cast(id_unidade as string), ''), '-', coalesce(cast(mes_referencia as string), '')) as identificador,
        concat(
            'atendimentos: ', cast(quantidade_atendimentos as string), ' vs ', cast(array_length(atendimentos) as string),
            ' | evolucoes: ', cast(quantidade_evolucoes as string), ' vs ', cast(array_length(evolucoes) as string)
        ) as motivo
    from {{ ref('int_resumo') }}
    where
        quantidade_atendimentos != array_length(atendimentos)
        or quantidade_evolucoes != array_length(evolucoes)
),

-- 3. Paridade de famílias referenciadas nas participações da pessoa na unidade
familias_por_unidade as (
    select
        p.id_usuario_unidade,
        cast(p.usuario.id_usuario as string) as id_usuario,
        array(
            select distinct trim(prof.id_familia_referencia) as id_familia
            from unnest(p.atendimentos.registros) as a
            cross join unnest(a.profissionais) as prof
            where nullif(trim(prof.id_familia_referencia), '') is not null
            order by id_familia
        ) as esperadas,
        array(
            select trim(familia.id_familia) as id_familia
            from unnest(p.familias) as familia
            order by id_familia
        ) as obtidas
    from {{ ref('prontuario_eletronico') }} as p
),

inconsistencias_familias as (
    select
        'familias_nao_referenciadas' as tipo_validacao,
        id_usuario_unidade as identificador,
        concat('esperadas=', to_json_string(esperadas), ' vs obtidas=', to_json_string(obtidas)) as motivo
    from familias_por_unidade
    where to_json_string(esperadas) != to_json_string(obtidas)
),

-- 4. Teste unitário de lógica: desempate e desduplicação de participações em módulos
ranking_casos as (
    select [
        struct(
            42 as seq_atendimento, 'u' as modulo, 'N' as flag_cancelado, date '2026-01-02' as data_cadastro_atendimento,
            42 as id_usuario, 10 as id_familia, 'Psicólogo' as profissional_cbo
        ),
        struct(42, 'f', 'N', date '2026-01-01', 42, 10, 'Psicólogo'),
        struct(43, 'f', 'N', date '2026-01-01', 43, 10, 'Psicólogo'),
        struct(43, 'u', null, null, 43, 10, 'Psicólogo'),
        struct(44, 'u', 'S', date '2026-01-01', 44, 10, 'Psicólogo'),
        struct(45, 'u', 'N', date '2026-01-03', 45, 10, 'Psicólogo'),
        struct(46, 'f', 'N', date '2026-01-03', 45, 10, 'Psicólogo'),
        struct(47, 'u', 'N', date '2026-01-03', 47, 10, 'Psicólogo'),
        struct(47, 'f', 'N', date '2026-01-03', 47, 20, 'Psicólogo'),
        struct(48, 'f', 'N', date '2026-01-03', 48, 20, 'Psicólogo'),
        struct(48, 'f', 'N', date '2026-01-03', 48, 10, 'Psicólogo'),
        struct(48, 'f', 'N', date '2026-01-03', 48, 10, 'Educador social'),
        struct(48, 'f', 'N', date '2026-01-03', 48, 10, 'Educador social'),
        struct(49, 'u', 'N', date '2026-01-01', 49, 10, 'Psicólogo'),
        struct(49, 'u', 'N', date '2026-01-02', 50, 10, 'Psicólogo'),
        struct(51, 'f', 'N', date '2026-01-03', 51, 10, 'Psicólogo'),
        struct(52, 'u', 'N', date '2026-01-02', 51, 10, 'Psicólogo')
    ] as eventos
),

ranking_linhas as (
    select
        evento.*,
        posicao,
        7 as profissional_id,
        date '2026-01-01' as data_de_atendimento,
        'Recepção' as nome_atendimento_original,
        'CREAS' as unidade_atendimento,
        '10:00' as hora_de_atendimento,
        if(posicao = 12, 'z@example.test', 'a@example.test') as email,
        concat(cast(evento.seq_atendimento as string), '-7') as id_atendimento
    from ranking_casos, unnest(eventos) as evento with offset as posicao
),

ranking_candidatos as (
    select * except (posicao)
    from ranking_linhas
    order by posicao
),

ranking_candidatos_invertidos as (
    select * except (posicao)
    from ranking_linhas
    order by posicao desc
),

ranking_obtido as (
    select
        'direta' as ordem,
        a.*
    from ({{ selecionar_participacoes_atendimento('ranking_candidatos', campos_ranking, ['flag_cancelado']) }}) as a
    union all
    select
        'inversa' as ordem,
        a.*
    from ({{ selecionar_participacoes_atendimento('ranking_candidatos_invertidos', campos_ranking, ['flag_cancelado']) }}) as a
),

ranking_esperado as (
    select
        evento.*,
        ordem,
        'a@example.test' as email
    from unnest(['direta', 'inversa']) as ordem
    cross join unnest([
        struct(
            42 as seq_atendimento, 'f' as modulo, 'N' as flag_cancelado, date '2026-01-01' as data_cadastro_atendimento,
            42 as id_usuario, 10 as id_familia, 'Psicólogo' as profissional_cbo
        ),
        struct(43, 'u', null, null, 43, 10, 'Psicólogo'),
        struct(44, 'u', 'S', date '2026-01-01', 44, 10, 'Psicólogo'),
        struct(45, 'u', 'N', date '2026-01-03', 45, 10, 'Psicólogo'),
        struct(47, 'f', 'N', date '2026-01-03', 47, 20, 'Psicólogo'),
        struct(48, 'f', 'N', date '2026-01-03', 48, 10, 'Educador social'),
        struct(49, 'u', 'N', date '2026-01-01', 49, 10, 'Psicólogo'),
        struct(52, 'u', 'N', date '2026-01-02', 51, 10, 'Psicólogo')
    ]) as evento
),

ranking_comparacao as (
    select
        ordem,
        to_json_string((
            select as struct
                e.ordem,
                e.* except (ordem)
        )) as linha,
        1 as diferenca
    from ranking_esperado as e
    union all
    select
        ordem,
        to_json_string((select as struct a.* except (
            profissional_id, data_de_atendimento, nome_atendimento_original, unidade_atendimento,
            hora_de_atendimento, id_atendimento, cbo_unico_rank, atendimento_unico_rank
        ))) as linha,
        -1 as diferenca
    from ranking_obtido as a
),

falhas_ranking as (
    select
        'ranking_atendimentos_modulos' as tipo_validacao,
        concat(ordem, ':', linha) as identificador,
        concat('saldo_divergente: ', cast(sum(diferenca) as string)) as motivo
    from ranking_comparacao
    group by ordem, linha
    having sum(diferenca) != 0
),

-- 5. Teste unitário de lógica: agregação de serviços da família na unidade
servicos_familia as (
    select [
        struct(
            20 as id_unidade,
            'Unidade B' as nome_unidade,
            'Serviço B' as nome_servico,
            date '2026-01-01' as data_cadastro,
            cast(null as date) as data_cancelamento
        ),
        struct(
            cast(null as int64), cast(null as string), 'Serviço sem unidade',
            date '2026-01-02', cast(null as date)
        )
    ] as servicos
),

servicos_unidades as (
    select id_unidade from unnest([10, 20, cast(null as int64)]) as id_unidade
),

servicos_candidato as (
    select
        u.id_unidade,
        {{ servicos_da_familia_na_unidade('f.servicos', 'u.id_unidade') }} as servicos
    from servicos_familia as f cross join servicos_unidades as u
),

falhas_servicos as (
    select
        'servicos_familia_na_unidade' as tipo_validacao,
        'filtro_ou_nome_servico_invalido' as motivo,
        coalesce(cast(id_unidade as string), 'null') as identificador
    from servicos_candidato
    where
        array_length(servicos) != if(id_unidade = 20, 1, 0)
        or (id_unidade = 20 and servicos[safe_offset(0)].nome_servico is distinct from 'Serviço B')
),

-- 6. Traduções obrigatórias de Alta Complexidade e grau de dependência
inconsistencias_traducoes_alta as (
    select
        'grau_dependencia_sem_traducao' as tipo_validacao,
        p.id_usuario_unidade as identificador,
        concat('grau_dependencia=', p.usuario.grau_dependencia) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    where p.usuario.grau_dependencia in ('1', '2', '3')
    union all
    select
        'motivo_saida_sem_traducao' as tipo_validacao,
        p.id_usuario_unidade as identificador,
        concat('motivo_saida=', p.alta_complexidade.motivo_saida) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    where length(trim(coalesce(p.alta_complexidade.motivo_saida, ''))) = 1
    union all
    select
        'motivo_saida_registro_sem_traducao' as tipo_validacao,
        concat(cast(p.id_usuario as string), ':', cast(r.id_ciclo as string)) as identificador,
        concat('motivo_saida=', r.motivo_saida) as motivo
    from {{ ref('alta_complexidade') }} as p, unnest(p.registros) as r
    where length(trim(coalesce(r.motivo_saida, ''))) = 1
    union all
    select
        'flag_droga_fora_do_dominio' as tipo_validacao,
        p.id_usuario_unidade as identificador,
        concat('flag_droga=', p.alta_complexidade.flag_droga) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    where
        p.alta_complexidade.flag_droga is not null
        and p.alta_complexidade.flag_droga not in ('Sim', 'Não')
),

-- 7. Coerência temporal, paridade e contrato da struct creas
dim_creas_chaves as (
    select concat(cast(c.id_usuario as string), ':', coalesce(cast(r.id_unidade as string), '')) as id_usuario_unidade
    from {{ ref('creas') }} as c
    cross join unnest(c.registros) as r
),

prontuario_creas_chaves as (
    select id_usuario_unidade
    from {{ ref('prontuario_eletronico') }}
    where array_length(creas.registros) > 0
),

inconsistencias_creas as (
    select
        'creas_invariante_ou_contrato' as tipo_validacao,
        p.id_usuario_unidade as identificador,
        case
            when array_length(p.creas.registros) > 1 then 'registros_multiplicados'
            when
                array_length(p.creas.registros) = 1
                and to_json_string(struct({{ campos_perfil_creas('p.creas') }}))
                != to_json_string(struct({{ campos_perfil_creas('p.creas.registros[offset(0)]') }}))
                then 'raiz_diverge_registro'
            when {{ data_ocorrencia_parse('p.creas.mse_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.mse_data_inclusao') }}
                then 'mse_desligamento_anterior_inclusao'
            when {{ data_ocorrencia_parse('p.creas.peti_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.peti_data_inclusao') }}
                then 'peti_desligamento_anterior_inclusao'
            when p.creas.paefi_data_desligamento < p.creas.paefi_data_inclusao
                then 'paefi_desligamento_anterior_inclusao'
            when {{ data_ocorrencia_parse('p.creas.penas_alternativas_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.penas_alternativas_data_inicio') }}
                then 'penas_desligamento_anterior_inicio'
            else 'string_vazia_em_creas'
        end as motivo
    from {{ ref('prontuario_eletronico') }} as p
    where
        array_length(p.creas.registros) > 1
        or (
            array_length(p.creas.registros) = 1
            and to_json_string(struct({{ campos_perfil_creas('p.creas') }}))
            != to_json_string(struct({{ campos_perfil_creas('p.creas.registros[offset(0)]') }}))
        )
        or {{ data_ocorrencia_parse('p.creas.mse_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.mse_data_inclusao') }}
        or {{ data_ocorrencia_parse('p.creas.peti_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.peti_data_inclusao') }}
        or p.creas.paefi_data_desligamento < p.creas.paefi_data_inclusao
        or {{ data_ocorrencia_parse('p.creas.penas_alternativas_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.penas_alternativas_data_inicio') }}
        or '' in (
            p.creas.mse_data_inclusao,
            p.creas.mse_medida_aplicada,
            p.creas.mse_status,
            p.creas.mse_tipo_ato_infracional,
            p.creas.mse_adolescente_em_reinfracao,
            p.creas.mse_data_desligamento,
            p.creas.mse_motivo_desligamento,
            p.creas.peti_data_inclusao,
            p.creas.peti_data_desligamento,
            p.creas.paefi_motivo_desligamento,
            p.creas.penas_alternativas_data_inicio,
            p.creas.penas_alternativas_data_desligamento
        )
    union all
    select
        'creas_paridade_dim_vs_prontuario' as tipo_validacao,
        coalesce(d.id_usuario_unidade, p.id_usuario_unidade) as identificador,
        if(d.id_usuario_unidade is null, 'apenas_no_prontuario', 'apenas_na_dim_creas') as motivo
    from dim_creas_chaves as d
    full outer join prontuario_creas_chaves as p
        on d.id_usuario_unidade = p.id_usuario_unidade
    where d.id_usuario_unidade is null or p.id_usuario_unidade is null
)

select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_unidades
union all
select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_historico_mensal
union all
select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_familias
union all
select
    tipo_validacao,
    identificador,
    motivo
from falhas_ranking
union all
select
    tipo_validacao,
    identificador,
    motivo
from falhas_servicos
union all
select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_traducoes_alta
union all
select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_creas
