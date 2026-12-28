{{ config(tags=['planilha_unificada']) }}
-- depends_on: {{ ref('int_resumo') }}
-- depends_on: {{ ref('prontuario_eletronico') }}

{% set campos_ranking = [
    'seq_atendimento', 'modulo', 'data_cadastro_atendimento', 'id_usuario',
    'id_familia', 'profissional_cbo', 'email'
] %}

with
-- 1. Isolamento de unidades nas listas aninhadas
inconsistencias_unidades as (
    {% for lista in ['projetos_sociais', 'atendimentos.registros', 'evolucoes.registros', 'centro_pop.registros', 'centro_pop.historico_mensal', 'creas.registros', 'alta_complexidade'] %}
        select
            'unidade_inconsistente_{{ lista }}' as tipo_validacao,
            cast(p.usuario.id_usuario as string) as identificador,
            concat(
                'id_unidade_linha=', coalesce(p.id_unidade, ''),
                ' vs id_unidade_registro=', coalesce(cast(r.id_unidade as string), '')
            ) as motivo
        from {{ ref('prontuario_eletronico') }} as p, unnest(p.{{ lista }}) as r
        where p.id_unidade != coalesce(cast(r.id_unidade as string), '')
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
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
        concat(p.id_usuario_unidade, ':', coalesce(a.id_ciclo, 'NULL'), ':', coalesce(a.mes_referencia, 'NULL')) as identificador,
        concat('motivo_saida=', a.motivo_saida) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade) as a
    where length(trim(coalesce(a.motivo_saida, ''))) = 1
    union all
    select
        'motivo_saida_registro_sem_traducao' as tipo_validacao,
        concat(cast(p.id_usuario as string), ':', cast(r.id_ciclo as string)) as identificador,
        concat('motivo_saida=', r.motivo_saida) as motivo
    from {{ ref('alta_complexidade') }} as p, unnest(p.registros) as r
    where length(trim(coalesce(r.motivo_saida, ''))) = 1
    union all
    select
        'alta_complexidade_campo_nulo_ou_invalido' as tipo_validacao,
        concat(
            p.id_usuario_unidade, ':',
            coalesce(a.id_ciclo, 'NULL'), ':',
            coalesce(a.mes_referencia, 'NULL')
        ) as identificador,
        concat(
            'status=', coalesce(a.status_acolhimento, 'NULL'),
            ' | flag_droga=', coalesce(a.flag_droga, 'NULL'),
            ' | dias=', coalesce(a.tempo_permanencia_dias, 'NULL')
        ) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade) as a
    where
        a.id_ciclo is null
        or a.id_unidade is null
        or a.nome_unidade is null
        or a.data_entrada is null
        or a.data_saida is null
        or a.status_acolhimento is null
        or a.motivo_saida is null
        or a.tempo_permanencia_dias is null
        or a.id_familia is null
        or a.flag_droga is null
        or a.drogas_descricao is null
        or a.drogas_categoria is null
        or a.mes_referencia is null
        or nullif(a.id_ciclo, '') is null
        or nullif(a.id_unidade, '') is null
        or nullif(trim(a.nome_unidade), '') is null
        or nullif(a.data_entrada, '') is null
        or nullif(a.mes_referencia, '') is null
        or nullif(a.tempo_permanencia_dias, '') is null
        or a.status_acolhimento not in ('Acolhido', 'Desligado')
        or a.flag_droga not in ('Sim', 'Não', 'Não informado')
    union all
    select
        'flag_droga_inconsistente_com_drogas' as tipo_validacao,
        concat(p.id_usuario_unidade, ':', coalesce(a.id_ciclo, 'NULL'), ':', coalesce(a.mes_referencia, 'NULL')) as identificador,
        concat(
            'flag_droga=', coalesce(a.flag_droga, 'NULL'),
            ' | drogas=', coalesce(a.drogas_descricao, 'NULL')
        ) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade) as a
    where
        nullif(a.drogas_descricao, '') is not null
        and a.flag_droga = 'Não informado'
    union all
    select
        'motivo_saida_desligado_nulo' as tipo_validacao,
        concat(p.id_usuario_unidade, ':', coalesce(a.id_ciclo, 'NULL'), ':', coalesce(a.mes_referencia, 'NULL')) as identificador,
        concat('id_ciclo=', coalesce(a.id_ciclo, 'NULL')) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade) as a
    where
        a.status_acolhimento = 'Desligado'
        and nullif(trim(a.motivo_saida), '') is null
    union all
    select
        'datas_alta_corrompidas' as tipo_validacao,
        concat(p.id_usuario_unidade, ':', coalesce(a.id_ciclo, 'NULL'), ':', coalesce(a.mes_referencia, 'NULL')) as identificador,
        concat(
            'entrada=', coalesce(a.data_entrada, 'NULL'),
            ' | saida=', coalesce(a.data_saida, 'NULL')
        ) as motivo
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade) as a
    where
        safe_cast(nullif(a.data_entrada, '') as date) < date '1980-01-01'
        or safe_cast(nullif(a.data_saida, '') as date) > current_date('America/Sao_Paulo')
        or (
            nullif(a.data_saida, '') is not null
            and safe_cast(nullif(a.data_saida, '') as date) < safe_cast(nullif(a.data_entrada, '') as date)
        )
),

-- 7. Paridade da Alta Complexidade com mart_acolhimento_diaria
-- Decisão de negócio: a mart exclui unidades do tipo "Moradia Primeiro" e o
-- prontuário segue sem esse recorte; a paridade cobre apenas as demais unidades.
unidades_moradia_primeiro as (
    select cast(id_unidade as string) as id_unidade
    from {{ ref('dim_unidades') }}
    where nome_tipo = 'Moradia Primeiro'
),

alta_permanencia_pe_publicada as (
    select
        p.id_usuario,
        p.id_unidade,
        safe_cast(nullif(m.id_ciclo, '') as int64) as id_ciclo,
        safe_cast(nullif(m.mes_referencia, '') as date) as mes_referencia,
        count(*) as registros,
        max(safe_cast(nullif(m.tempo_permanencia_dias, '') as int64)) as dias
    from {{ ref('prontuario_eletronico') }} as p
    cross join unnest(p.alta_complexidade) as m
    where
        coalesce(cast(p.id_unidade as string), '') not in (
            select u.id_unidade
            from unidades_moradia_primeiro as u
        )
    group by p.id_usuario, p.id_unidade, id_ciclo, mes_referencia
),

alta_permanencia_esperada as (
    select
        d.seqciclo as id_ciclo,
        cast(d.seqpac as string) as id_usuario,
        coalesce(cast(c.id_unidade as string), '') as id_unidade,
        date_trunc(d.data_referencia, month) as mes_referencia,
        count(distinct d.data_referencia) as dias
    from {{ ref('mart_acolhimento_diaria') }} as d
    left join {{ ref('raw_usuarios_acolhimentos') }} as c
        on d.seqpac = c.id_usuario and d.seqciclo = c.id_ciclo
    group by d.seqpac, c.id_unidade, d.seqciclo, mes_referencia
),

alta_ciclos_esperados as (
    select
        id_usuario,
        id_unidade,
        id_ciclo,
        max(mes_referencia) as mes_referencia,
        sum(dias) as dias
    from alta_permanencia_esperada
    group by id_usuario, id_unidade, id_ciclo
),

alta_permanencia_publicada as (
    select
        m.id_ciclo,
        m.mes_referencia,
        cast(p.id_usuario as string) as id_usuario,
        coalesce(cast(m.id_unidade as string), '') as id_unidade,
        count(*) as registros,
        max(m.tempo_permanencia_dias) as dias
    from {{ ref('alta_complexidade') }} as p
    cross join unnest(p.historico_mensal) as m
    where
        coalesce(cast(m.id_unidade as string), '') not in (
            select u.id_unidade
            from unidades_moradia_primeiro as u
        )
    group by p.id_usuario, m.id_unidade, m.id_ciclo, m.mes_referencia
),

alta_ciclos_publicados as (
    select
        r.id_ciclo,
        cast(p.id_usuario as string) as id_usuario,
        coalesce(cast(r.id_unidade as string), '') as id_unidade,
        count(*) as registros,
        max(r.mes_referencia) as mes_referencia,
        max(r.tempo_permanencia_dias) as dias
    from {{ ref('alta_complexidade') }} as p
    cross join unnest(p.registros) as r
    where
        coalesce(cast(r.id_unidade as string), '') not in (
            select u.id_unidade
            from unidades_moradia_primeiro as u
        )
    group by p.id_usuario, r.id_unidade, r.id_ciclo
),

alta_unidades_esperadas as (
    select distinct
        id_usuario,
        id_unidade
    from alta_ciclos_esperados
),

alta_presenca_unidades as (
    select
        p.id_usuario,
        p.id_unidade,
        array_length(p.alta_complexidade) as qtd_itens,
        (u.id_usuario is not null) as possui_ciclo_esperado
    from {{ ref('prontuario_eletronico') }} as p
    left join alta_unidades_esperadas as u
        on
            p.id_usuario = u.id_usuario
            and p.id_unidade = u.id_unidade
    where
        coalesce(cast(p.id_unidade as string), '') not in (
            select mp.id_unidade
            from unidades_moradia_primeiro as mp
        )
),

inconsistencias_paridade_alta as (
    select
        'alta_complexidade_historico_mensal_pe' as tipo_validacao,
        concat(
            coalesce(e.id_usuario, p.id_usuario), ':',
            coalesce(e.id_unidade, p.id_unidade), ':',
            cast(coalesce(e.id_ciclo, p.id_ciclo) as string), ':',
            cast(coalesce(e.mes_referencia, p.mes_referencia) as string)
        ) as identificador,
        concat(
            'dias_esperados=', coalesce(cast(e.dias as string), 'NULL'),
            ' vs dias_publicados=', coalesce(cast(p.dias as string), 'NULL'),
            ' | registros=', coalesce(cast(p.registros as string), 'NULL')
        ) as motivo
    from alta_permanencia_esperada as e
    full join alta_permanencia_pe_publicada as p
        on
            e.id_usuario = p.id_usuario
            and e.id_unidade = p.id_unidade
            and e.id_ciclo = p.id_ciclo
            and e.mes_referencia = p.mes_referencia
    where e.dias is null or p.registros is distinct from 1 or p.dias is distinct from e.dias
    union all
    select
        'alta_complexidade_historico_mensal' as tipo_validacao,
        concat(
            coalesce(e.id_usuario, p.id_usuario), ':',
            coalesce(e.id_unidade, p.id_unidade), ':',
            cast(coalesce(e.id_ciclo, p.id_ciclo) as string), ':',
            cast(coalesce(e.mes_referencia, p.mes_referencia) as string)
        ) as identificador,
        concat(
            'dias_esperados=', coalesce(cast(e.dias as string), 'NULL'),
            ' vs dias_publicados=', coalesce(cast(p.dias as string), 'NULL'),
            ' | registros=', coalesce(cast(p.registros as string), 'NULL')
        ) as motivo
    from alta_permanencia_esperada as e
    full join alta_permanencia_publicada as p
        on
            e.id_usuario = p.id_usuario
            and e.id_unidade = p.id_unidade
            and e.id_ciclo = p.id_ciclo
            and e.mes_referencia = p.mes_referencia
    where e.dias is null or p.registros is distinct from 1 or p.dias is distinct from e.dias
    union all
    select
        'alta_complexidade_registros' as tipo_validacao,
        concat(
            coalesce(e.id_usuario, p.id_usuario), ':',
            coalesce(e.id_unidade, p.id_unidade), ':',
            cast(coalesce(e.id_ciclo, p.id_ciclo) as string)
        ) as identificador,
        concat(
            'dias_esperados=', coalesce(cast(e.dias as string), 'NULL'),
            ' vs dias_publicados=', coalesce(cast(p.dias as string), 'NULL'),
            ' | mes_esperado=', coalesce(cast(e.mes_referencia as string), 'NULL'),
            ' vs mes_publicado=', coalesce(cast(p.mes_referencia as string), 'NULL'),
            ' | registros=', coalesce(cast(p.registros as string), 'NULL')
        ) as motivo
    from alta_ciclos_esperados as e
    full join alta_ciclos_publicados as p
        on
            e.id_usuario = p.id_usuario
            and e.id_unidade = p.id_unidade
            and e.id_ciclo = p.id_ciclo
    where
        e.dias is null
        or p.registros is distinct from 1
        or p.dias is distinct from e.dias
        or p.mes_referencia is distinct from e.mes_referencia
    union all
    select
        'alta_complexidade_presenca_unidades' as tipo_validacao,
        concat(id_usuario, ':', id_unidade) as identificador,
        concat(
            'qtd_itens=', coalesce(cast(qtd_itens as string), 'NULL'),
            ' | possui_ciclo_esperado=', cast(possui_ciclo_esperado as string)
        ) as motivo
    from alta_presenca_unidades
    where
        (not possui_ciclo_esperado and coalesce(qtd_itens, 0) > 0)
        or (possui_ciclo_esperado and coalesce(qtd_itens, 0) = 0)
),

-- 8. Classificação após o ranking, com preservação da ordem e dos dados originais.
casos_classificacao as (
    select * from unnest([
        struct(
            'recepcao_por_tipo' as caso, 'Recepção - Tutor' as tipo_atendimento_descricao,
            1 as id_profissional, 'Psicólogo CREAS' as cbo_original, 'Psicólogo' as cbo_esperado,
            'Atendimento Recepção' as classe_esperada, 'Atendimento Recepção' as classe_evento, 0 as posicao
        ),
        struct('recepcao_por_cadastro', 'Atendimento', 99, 'Advogado', 'Advogado', 'Atendimento Recepção', 'Atendimento Recepção', 0),
        struct('busca_ativa_por_cadastro_recepcao', 'Busca Ativa - Família localizada', 99, 'Assistente administrativo', 'Assistente administrativo', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('busca_ativa_com_cadunico', 'CadÚnico - Busca Ativa', 2, '  Orientador Social CREAS  ', 'Orientador social', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('recepcao_por_cbo', 'CadÚnico - Atualização', 2, '  Orientador Social CREAS  ', 'Orientador social', 'Atendimento Recepção', 'Atendimento Recepção', 0),
        struct('typo_assistente_admin', 'CadÚnico - Atualização', 13, 'Assistente admnistrativo SECID', 'Assistente administrativo', 'Atendimento Recepção', 'Atendimento Recepção', 0),
        struct('nutricionista_secid', 'Atendimento', 14, 'Nutricionista - SECID', 'Nutricionista', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('advogado_centro_pop', 'CadÚnico', 3, 'Advogado CENTRO POP', 'Advogado', 'Atendimento Técnico', 'Atendimento Técnico', 0),
        struct('busca_ativa', 'Busca Ativa', 4, 'Assistente Social CREAS', 'Assistente social', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('tutor_por_tipo', 'Acompanhamento Tutor', 5, 'Pedagogo', 'Pedagogo', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('tutor_por_cbo', 'Atendimento', 6, 'Tutor Social', 'Tutor', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('entrevistador', 'CadÚnico', 7, 'Entrevistador Social', 'Entrevistador social', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('ocupacao_ausente', cast(null as string), cast(null as int64), cast(null as string), null, 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('cbo_sem_de_para', 'Atendimento', 8, '  Enfermagem  ', '  Enfermagem  ', 'Outros Atendimentos', 'Outros Atendimentos', 0),
        struct('historico_compartilhado', 'CadÚnico', 12, 'Educador social CENTRO POP', 'Educador social', 'Atendimento Recepção', 'Atendimento Recepção', 0),
        struct('historico_compartilhado', 'CadÚnico', 9, 'Psicólogo', 'Psicólogo', 'Atendimento Técnico', 'Atendimento Recepção', 1),
        struct('historico_compartilhado', 'CadÚnico', 10, 'Entrevistador Social', 'Entrevistador social', 'Outros Atendimentos', 'Atendimento Recepção', 2),
        struct('tecnico_e_outros', 'Atendimento', 11, 'Tutor Social', 'Tutor', 'Outros Atendimentos', 'Atendimento Técnico', 0),
        struct('tecnico_e_outros', 'Atendimento', 10, 'Assistente social', 'Assistente social', 'Atendimento Técnico', 'Atendimento Técnico', 1)
    ])
),

atendimentos_classificacao as (
    select
        caso,
        tipo_atendimento_descricao,
        classe_evento,
        array_agg(struct(
            id_profissional,
            'CADASTRANTE' as nome_profissional,
            if(cbo_original is null, cast([] as array<string>), [cbo_original]) as descricoes_cbo,
            cbo_original as cbo_principal_descricao,
            'CBO legado' as profissional_cbo,
            'Classificação legada' as classificacao_atendimento
        ) order by posicao) as profissionais,
        array_agg(struct(
            id_profissional,
            'CADASTRANTE' as nome_profissional,
            if(cbo_original is null, cast([] as array<string>), [cbo_original]) as descricoes_cbo,
            cbo_esperado as cbo_principal_descricao,
            cbo_esperado as profissional_cbo,
            classe_esperada as classificacao_atendimento
        ) order by posicao) as profissionais_esperados
    from casos_classificacao
    group by caso, tipo_atendimento_descricao, classe_evento
),

arrays_classificacao as (
    select
        array_agg(struct(
            caso,
            tipo_atendimento_descricao,
            'Classificação legada' as classificacao_atendimento,
            profissionais
        ) order by caso) as atendimentos,
        array_agg(struct(
            caso,
            tipo_atendimento_descricao,
            classe_evento as classificacao_atendimento,
            profissionais_esperados as profissionais
        ) order by caso) as esperados
    from atendimentos_classificacao
),

falhas_classificacao as (
    select
        'classificacao_atendimentos_prontuario' as tipo_validacao,
        'casos_sinteticos' as identificador,
        'Classificação, CBO, cardinalidade, dados originais ou ordem divergente' as motivo
    from arrays_classificacao as a
    where
        to_json_string({{ classificar_atendimentos_prontuario('a.atendimentos', '[99]') }})
        is distinct from to_json_string(a.esperados)
),

-- 9. Coerência temporal, paridade e contrato da struct creas
creas_checagens as (
    select
        p.id_usuario_unidade as identificador,
        case
            when array_length(p.creas.registros) > 1 then 'registros_multiplicados'
            when
                array_length(p.creas.registros) = 1
                and to_json_string(struct({{ campos_perfil_creas('p.creas') }}))
                != to_json_string(struct({{ campos_perfil_creas('p.creas.registros[offset(0)]') }}))
                then 'raiz_diverge_registro'
            when
                array_length(p.creas.registros) > 0
                and coalesce(
                    p.creas.mse_data_inclusao,
                    p.creas.mse_medida_aplicada,
                    p.creas.mse_status,
                    p.creas.mse_tipo_ato_infracional,
                    p.creas.mse_adolescente_em_reinfracao,
                    p.creas.mse_data_desligamento,
                    p.creas.mse_motivo_desligamento,
                    p.creas.peti_data_inclusao,
                    p.creas.peti_data_desligamento,
                    cast(p.creas.paefi_data_inclusao as string),
                    cast(p.creas.paefi_data_desligamento as string),
                    p.creas.paefi_motivo_desligamento,
                    p.creas.penas_alternativas_data_inicio,
                    p.creas.penas_alternativas_data_desligamento
                ) is null
                then 'creas_registro_todos_campos_nulos'
            when p.creas.flag_possui_registro is distinct from if(array_length(p.creas.registros) > 0, 'Sim', 'Não')
                then 'creas_flag_possui_registro_divergente'
            when {{ data_ocorrencia_parse('p.creas.mse_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.mse_data_inclusao') }}
                then 'mse_desligamento_anterior_inclusao'
            when {{ data_ocorrencia_parse('p.creas.peti_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.peti_data_inclusao') }}
                then 'peti_desligamento_anterior_inclusao'
            when p.creas.paefi_data_desligamento < p.creas.paefi_data_inclusao
                then 'paefi_desligamento_anterior_inclusao'
            when {{ data_ocorrencia_parse('p.creas.penas_alternativas_data_desligamento') }} < {{ data_ocorrencia_parse('p.creas.penas_alternativas_data_inicio') }}
                then 'penas_desligamento_anterior_inicio'
            when
                '' in (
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
                then 'string_vazia_em_creas'
            when (u.tipo_unidade is not distinct from 'CREAS') is distinct from (p.creas.mes_referencia is not null)
                then 'creas_mes_referencia_tipologia'
            when p.creas.mes_referencia != date_trunc(p.creas.mes_referencia, month)
                then 'creas_mes_referencia_nao_truncado'
            when
                exists (
                    select 1
                    from
                        unnest([
                            p.creas.flag_mse_cumprimento_la,
                            p.creas.flag_mse_cumprimento_psc,
                            p.creas.flag_mse_acompanhamento,
                            p.creas.flag_mse_inclusao_la,
                            p.creas.flag_mse_inclusao_psc,
                            p.creas.flag_mse_inclusao_la_psc,
                            p.creas.flag_peti_acompanhamento,
                            p.creas.flag_paefi_acompanhamento,
                            p.creas.flag_paefi_atendido,
                            p.creas.flag_penas_alternativas_cumprimento,
                            p.creas.flag_guarda_subsidiada,
                            p.creas.flag_violacao_situacao_rua,
                            p.creas.flag_violacao_abuso_exploracao_sexual,
                            p.creas.flag_violacao_domestica_familiar,
                            p.creas.flag_violacao_violencia_pessoa_idosa,
                            p.creas.flag_violacao_negligencia_abandono_idoso,
                            p.creas.flag_violacao_outros_direitos
                        ]) as flag
                    where flag is not null and (flag not in ('Sim', 'Não') or p.creas.mes_referencia is null)
                )
                then 'creas_flag_indicador_invalida'
            when
                exists (
                    select 1
                    from
                        unnest([
                            p.creas.quantidade_atendimentos_tecnicos,
                            p.creas.quantidade_atendimentos_individualizados,
                            p.creas.quantidade_visitas_domiciliares,
                            p.creas.quantidade_participacoes_grupo,
                            p.creas.quantidade_participacoes_vivencias
                        ]) as quantidade
                    where quantidade is not null and (quantidade < 0 or p.creas.mes_referencia is null)
                )
                then 'creas_quantidade_indicador_invalida'
            {% if not var('creas_ids_atividades_vivencias', []) %}
                when p.creas.quantidade_participacoes_vivencias is distinct from p.creas.quantidade_participacoes_grupo
                    then 'creas_vivencias_divergente'
            {% endif %}
            when
                p.creas.mes_referencia is not null
                and (p.creas.flag_violacao_domestica_familiar is null or p.creas.flag_violacao_outros_direitos is null)
                then 'creas_violacao_sem_classificacao'
            when
                p.creas.quantidade_atendimentos_tecnicos is distinct from (
                    p.creas.quantidade_atendimentos_individualizados
                    + p.creas.quantidade_visitas_domiciliares
                    + p.creas.quantidade_participacoes_grupo
                )
                then 'creas_atendimentos_tecnicos_divergente'
            when
                (p.creas.flag_mse_cumprimento_la = 'Sim' or p.creas.flag_mse_cumprimento_psc = 'Sim')
                and p.creas.flag_mse_acompanhamento is distinct from 'Sim'
                then 'creas_mse_cumprimento_sem_acompanhamento'
            when
                p.creas.mes_referencia is null
                and coalesce(
                    p.creas.peti_data_primeira_inclusao,
                    p.creas.data_ultimo_atendimento_individualizado_visita,
                    p.creas.data_ultimo_procedimento_participacao
                ) is not null
                then 'creas_data_indicador_fora_creas'
        end as motivo
    from {{ ref('prontuario_eletronico') }} as p
    left join {{ ref('dim_unidades') }} as u on safe_cast(p.id_unidade as int64) = u.id_unidade
),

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
        identificador,
        motivo
    from creas_checagens
    where motivo is not null
    union all
    select
        'creas_paridade_dim_vs_prontuario' as tipo_validacao,
        coalesce(d.id_usuario_unidade, p.id_usuario_unidade) as identificador,
        if(d.id_usuario_unidade is null, 'apenas_no_prontuario', 'apenas_na_dim_creas') as motivo
    from dim_creas_chaves as d
    full outer join prontuario_creas_chaves as p
        on d.id_usuario_unidade = p.id_usuario_unidade
    where d.id_usuario_unidade is null or p.id_usuario_unidade is null
),

-- 10. Paridade entre arrays do usuário e versões escalares de texto
listas_texto_usuario as (
    select
        id_usuario_unidade as identificador,
        usuario.beneficios_descricao,
        usuario.deficiencias_descricao,
        usuario.violacoes_descricao,
        coalesce((
            select string_agg(cast(x.descricao as string), ', ' order by posicao)
            from unnest(usuario.beneficio) as x with offset as posicao
            where nullif(trim(cast(x.descricao as string)), '') is not null
        ), '') as beneficios_esperado,
        coalesce((
            select string_agg(cast(x.descricao as string), ', ' order by posicao)
            from unnest(usuario.deficiencia) as x with offset as posicao
            where nullif(trim(cast(x.descricao as string)), '') is not null
        ), '') as deficiencias_esperado,
        coalesce((
            select string_agg(cast(x.descricao as string), ', ' order by posicao)
            from unnest(usuario.violacoes) as x with offset as posicao
            where nullif(trim(cast(x.descricao as string)), '') is not null
        ), '') as violacoes_esperado
    from {{ ref('prontuario_eletronico') }}
),

inconsistencias_listas_texto as (
    select
        'usuario_listas_texto' as tipo_validacao,
        identificador,
        concat(
            'beneficios=', coalesce(beneficios_descricao, 'NULL'),
            ' | deficiencias=', coalesce(deficiencias_descricao, 'NULL'),
            ' | violacoes=', coalesce(violacoes_descricao, 'NULL')
        ) as motivo
    from listas_texto_usuario
    where
        beneficios_descricao is distinct from beneficios_esperado
        or deficiencias_descricao is distinct from deficiencias_esperado
        or violacoes_descricao is distinct from violacoes_esperado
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
from inconsistencias_paridade_alta
union all
select
    tipo_validacao,
    identificador,
    motivo
from falhas_classificacao
union all
select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_creas
union all
select
    tipo_validacao,
    identificador,
    motivo
from inconsistencias_listas_texto
