{{ config(tags=['planilha_unificada', 'pu_dimensoes']) }}

{#
    Catálogo único dos formulários CREAS.
    Cada assunto define:
      - titulo: título exato do formulário no AcolheRio (int_formularios)
      - campos: pares (rótulo no formulário HTML, nome da coluna no perfil)
#}
{% set formularios_creas = {
    'mse': {
        'titulo': 'CREAS - MSE - Medidas Socioeducativas',
        'campos': [
            ('- Com que frequência vai à casa da família ou pessoa de referência?', 'mse_com_que_frequencia_vai_a_casa_da_familia_ou_pessoa_de_referencia'),
            ('- Com quem moraria?', 'mse_com_quem_moraria'),
            ('1º Bimestre  [Documentação]', 'mse_1o_bimestre_documentacao'),
            ('1º Bimestre [Benefícios]', 'mse_1o_bimestre_beneficios'),
            ('1º Bimestre [CadÚnico]', 'mse_1o_bimestre_cadunico'),
            ('1º Bimestre [Localização]', 'mse_1o_bimestre_localizacao'),
            ('1º Bimestre [Outras Ações]', 'mse_1o_bimestre_outras_acoes'),
            ('1º Bimestre [Saúde]', 'mse_1o_bimestre_saude'),
            ('Adolescente em reinfração?', 'mse_adolescente_em_reinfracao'),
            ('Adolescente tem histórico de cumprimento de MSE em meio fechado ou semiliberdade?', 'mse_adolescente_tem_historico_de_cumprimento_de_mse_em_meio_fechado_ou_semiliberdade'),
            ('Avaliação Técnica Bimestral  | 1º Bimestre', 'mse_avaliacao_tecnica_bimestral_1o_bimestre'),
            ('CRAS de Referência', 'mse_cras_de_referencia'),
            ('CREAS de Referência', 'mse_creas_de_referencia'),
            ('Carga horária', 'mse_carga_horaria'),
            ('Com quem residia anteriormente?', 'mse_com_quem_residia_anteriormente'),
            ('Data', 'mse_data'),
            ('Data de inclusão no MSE', 'mse_data_de_inclusao_no_mse'),
            ('Desdobramento', 'mse_desdobramento'),
            ('Em caso de cumprimento de MSE, qual o status?', 'mse_em_caso_de_cumprimento_de_mse_qual_o_status'),
            ('Em caso de cumprimento de PSC, qual o local?', 'mse_em_caso_de_cumprimento_de_psc_qual_o_local'),
            ('Endereço (CRAS)', 'mse_endereco_cras'),
            ('Endereço (CREAS)', 'mse_endereco_creas'),
            ('Especialidade', 'mse_especialidade'),
            ('Gostaria de retornar para casa ou convívio anterior?', 'mse_gostaria_de_retornar_para_casa_ou_convivio_anterior'),
            ('Gostaria de retornar para casa ou convívio anterior?  - Com quem moraria?', 'mse_gostaria_de_retornar_para_casa_ou_convivio_anterior_com_quem_moraria'),
            ('Local', 'mse_local'),
            ('Mantém contato com a Família ou pessoa de referência?', 'mse_mantem_contato_com_a_familia_ou_pessoa_de_referencia'),
            ('Mantém contato com a Família ou pessoa de referência?  - Com que frequência vai à casa da família ou pessoa de referência?', 'mse_mantem_contato_com_a_familia_ou_pessoa_de_referencia_com_que_frequencia_vai_a_casa_da_familia_ou_pessoa_de_referencia'),
            ('Medida aplicada', 'mse_medida_aplicada'),
            ('Nome do local de cumprimento de PSC', 'mse_nome_do_local_de_cumprimento_de_psc'),
            ('Outras atividades', 'mse_outras_atividades'),
            ('Por que se afastou da família ou pessoa de referência?', 'mse_por_que_se_afastou_da_familia_ou_pessoa_de_referencia'),
            ('Procedimento', 'mse_procedimento'),
            ('Profissional (CRAS)', 'mse_profissional_cras'),
            ('Profissional (CREAS)', 'mse_profissional_creas'),
            ('Quais atividades gostaria de participar?', 'mse_quais_atividades_gostaria_de_participar'),
            ('Registrar o que conseguiu cumprir e justificar o que não conseguiu cumprir no prazo estabelecido', 'mse_registrar_o_que_conseguiu_cumprir_e_justificar_o_que_nao_conseguiu_cumprir_no_prazo_estabelecido'),
            ('Serviço de proteção social ao adolescente em cumprimento de LA ou PSC', 'mse_servico_de_protecao_social_ao_adolescente_em_cumprimento_de_la_ou_psc'),
            ('Telefone (CRAS)', 'mse_telefone_cras'),
            ('Telefone (CREAS)', 'mse_telefone_creas'),
            ('Tempo de cumprimento', 'mse_tempo_de_cumprimento'),
            ('Tipo', 'mse_tipo'),
            ('Tipo de ato infracional', 'mse_tipo_de_ato_infracional'),
            ('Usuário Interditado?', 'mse_usuario_interditado'),
        ],
    },
    'mse_retorno': {
        'titulo': 'CREAS - MSE - RETORNO',
        'campos': [
            ('Adolescente em reinfração?', 'mse_retorno_adolescente_em_reinfracao'),
            ('Data do desligamento', 'mse_retorno_data_do_desligamento'),
            ('Desligamento', 'mse_retorno_desligamento'),
            ('Em caso de cumprimento de MSE, qual o status?', 'mse_retorno_em_caso_de_cumprimento_de_mse_qual_o_status'),
            ('Em caso de cumprimento de PSC, qual o local?', 'mse_retorno_em_caso_de_cumprimento_de_psc_qual_o_local'),
            ('Motivo do desligamento', 'mse_retorno_motivo_do_desligamento'),
            ('Nome do local de cumprimento de PSC', 'mse_retorno_nome_do_local_de_cumprimento_de_psc'),
        ],
    },
    'peti': {
        'titulo': 'CREAS - Adolescente em trabalho não regulamentado e PETI - Programa de Erradicação do Trabalho Infantil',
        'campos': [
            ('Data da inclusão no PETI', 'peti_data_da_inclusao_no_peti'),
            ('Demanda Inicial', 'peti_demanda_inicial'),
            ('Forma de acesso (informe a origem de acesso)', 'peti_forma_de_acesso_informe_a_origem_de_acesso'),
            ('Marcação nos campo CadÚnico', 'peti_marcacao_nos_campo_cadunico'),
            ('Orientações e Encaminhamentos', 'peti_orientacoes_e_encaminhamentos'),
            ('Outras demandas / vulnerabilidades', 'peti_outras_demandas_vulnerabilidades'),
            ('Outras formas de acesso', 'peti_outras_formas_de_acesso'),
            ('Outros', 'peti_outros'),
            ('Tipo de trabalho infantil', 'peti_tipo_de_trabalho_infantil'),
            ('É acompanhado em outro CREAS?', 'peti_e_acompanhado_em_outro_creas'),
            ('É necessário realizar a Gestão de Benefícios?', 'peti_e_necessario_realizar_a_gestao_de_beneficios'),
        ],
    },
    'scfv': {
        'titulo': 'CREAS - Participação em SCFV - Público prioritário / MSE e Trab. Infantil',
        'campos': [
            ('Data da solicitação do acolhimento', 'scfv_data_da_solicitacao_do_acolhimento'),
            ('Demanda de acolhimento institucional por decisão judicial?', 'scfv_demanda_de_acolhimento_institucional_por_decisao_judicial'),
            ('Nome do CRAS responsável', 'scfv_nome_do_cras_responsavel'),
            ('O usuário participa do SCFV (Serviço de Convivência e Fortalecimento de Vínculos)?', 'scfv_o_usuario_participa_do_scfv_servico_de_convivencia_e_fortalecimento_de_vinculos'),
            ('Oriundo de instituição de acolhimento interditado?', 'scfv_oriundo_de_instituicao_de_acolhimento_interditado'),
            ('Usuário Interditado?', 'scfv_usuario_interditado'),
            ('Órgão de origem do acolhimento', 'scfv_orgao_de_origem_do_acolhimento'),
        ],
    },
    'peti_desligamento': {
        'titulo': 'CREAS - PETI - DESLIGAMENTO - Programa de Erradicação do Trabalho Infantil',
        'campos': [
            ('Data do desligamento do PETI', 'peti_desligamento_data_do_desligamento_do_peti'),
            ('Motivo do desligamento', 'peti_desligamento_motivo_do_desligamento'),
            ('Outros', 'peti_desligamento_outros'),
        ],
    },
    'paefi_retorno': {
        'titulo': 'CREAS - PAEFI - RETORNO - Plano de Acompanhamento Familiar',
        'campos': [
            ('Data do desligamento', 'paefi_retorno_data_do_desligamento'),
            ('Motivos do Desligamento', 'paefi_retorno_motivos_do_desligamento'),
            ('Outros', 'paefi_retorno_outros'),
        ],
    },
    'penas_alternativas': {
        'titulo': 'CREAS - Penas e Medidas Alternativas',
        'campos': [
            ('Data em que o usuário se apresentou', 'penas_alternativas_data_em_que_o_usuario_se_apresentou'),
            ('Data de início da prestação de serviços', 'penas_alternativas_data_de_inicio_da_prestacao_de_servicos'),
            ('Tempo de cumprimento da pena alternativa', 'penas_alternativas_tempo_de_cumprimento_da_pena_alternativa'),
            ('Local onde está cumprindo a pena', 'penas_alternativas_local_onde_esta_cumprindo_a_pena'),
            ('Data do desligamento', 'penas_alternativas_data_do_desligamento'),
            ('Motivo do desligamento', 'penas_alternativas_motivo_do_desligamento'),
        ],
    },
} %}

with
-- 1. Entradas do domínio CREAS (formulários, Passo a Passo e serviço PAEFI)
formularios_por_usuario as (
    select
        p.id_usuario,
        array_agg(f order by f.data_evolucao, f.id_evolucao_modulo) as historico
    from ({{ agrupar_formularios(ref('int_formularios')) }}) as p
    inner join {{ ref('dim_usuarios') }} as u on p.id_usuario = u.id_usuario
    cross join unnest(p.formularios) as f
    where
        f.titulo_formulario in (
            {% for spec in formularios_creas.values() %}
                '{{ spec.titulo }}'{% if not loop.last %},{% endif %}
            {% endfor %}
        )
    group by p.id_usuario
),

participacoes_por_usuario as (
    select
        p.id_usuario,
        array_agg(
            struct(
                p.id_unidade,
                p.id_atividade,
                a.nome_atividade,
                p.data_presenca,
                p.hora_presenca
            ) order by p.data_presenca, {{ normalizar_hora_atendimento('p.hora_presenca') }}, p.id_atividade
        ) as participacoes
    from {{ ref('fct_presencas_usuarios') }} as p
    inner join {{ ref('dim_usuarios') }} as u on p.id_usuario = u.id_usuario
    inner join {{ ref('raw_atividades_grupo') }} as a on p.id_atividade = a.id_atividade
    where regexp_contains(a.nome_atividade, r'(?i)passo[ -]+a[ -]+passo')
    group by p.id_usuario
),

paefi_por_unidade as (
    select
        m.id_usuario,
        h.id_unidade,
        un.nome_unidade as paefi_nome_unidade,
        safe_cast(h.data_cadastro as date) as paefi_data_inclusao,
        safe_cast(h.data_cancelamento as date) as paefi_data_desligamento
    from {{ ref('int_familias') }} as f
    cross join unnest(f.membros) as m
    inner join {{ ref('dim_usuarios') }} as u on m.id_usuario = u.id_usuario
    inner join {{ ref('int_servicos_agregados') }} as s on f.id_familia = s.id_familia
    cross join unnest(s.servicos_historico) as h
    left join {{ ref('dim_unidades') }} as un on h.id_unidade = un.id_unidade
    where h.nome_servico_socioassistencial = 'PAEFI'
    qualify row_number() over (
        partition by m.id_usuario, h.id_unidade
        order by
            m.is_atual desc,
            safe_cast(h.data_cadastro as date) desc nulls last,
            safe_cast(h.data_cancelamento as date) desc nulls last,
            f.id_familia desc
    ) = 1
),

-- 2. Escopo geral por cidadão e pares (cidadão, unidade)
usuarios_creas as (
    select id_usuario from formularios_por_usuario
    union distinct
    select id_usuario from participacoes_por_usuario
    union distinct
    select id_usuario from paefi_por_unidade
),

perfil_geral as (
    select
        u.id_usuario,
        coalesce(f.historico, []) as historico,
        coalesce(p.participacoes, []) as participacoes
    from usuarios_creas as u
    left join formularios_por_usuario as f on u.id_usuario = f.id_usuario
    left join participacoes_por_usuario as p on u.id_usuario = p.id_usuario
),

escopo_unidade as (
    select distinct
        p.id_usuario,
        h.id_unidade
    from formularios_por_usuario as p
    cross join unnest(p.historico) as h
    union distinct
    select distinct
        p.id_usuario,
        h.id_unidade
    from participacoes_por_usuario as p
    cross join unnest(p.participacoes) as h
    union distinct
    select distinct
        id_usuario,
        id_unidade
    from paefi_por_unidade
),

-- 3. Último formulário de cada assunto e última participação por unidade
ultimos_formularios as (
    select
        p.id_usuario,
        h.id_unidade,
        un.nome_unidade,
        h.titulo_formulario,
        h.data_ocorrencia,
        h.data_evolucao,
        h.observacoes,
        h.campos,
        case h.titulo_formulario
            {% for assunto, spec in formularios_creas.items() %}
                when '{{ spec.titulo }}' then '{{ assunto }}'
            {% endfor %}
        end as assunto
    from formularios_por_usuario as p
    cross join unnest(p.historico) as h
    left join {{ ref('dim_unidades') }} as un on h.id_unidade = un.id_unidade
    qualify row_number() over (
        partition by p.id_usuario, h.id_unidade, assunto
        order by
            h.data_ocorrencia desc nulls last,
            h.data_evolucao desc nulls last,
            h.id_evolucao desc nulls last,
            h.id_evolucao_modulo desc
    ) = 1
),

ultima_participacao as (
    select
        p.id_usuario,
        h.id_unidade,
        un.nome_unidade as passo_a_passo_ultima_unidade,
        h.nome_atividade as passo_a_passo_ultima_atividade,
        h.data_presenca as passo_a_passo_ultima_data,
        h.hora_presenca as passo_a_passo_ultima_hora
    from participacoes_por_usuario as p
    cross join unnest(p.participacoes) as h
    left join {{ ref('dim_unidades') }} as un on h.id_unidade = un.id_unidade
    qualify row_number() over (
        partition by p.id_usuario, h.id_unidade
        order by
            h.data_presenca desc,
            {{ normalizar_hora_atendimento('h.hora_presenca') }} desc,
            h.id_atividade desc
    ) = 1
),

-- 4. Extração e pivot das respostas mapeadas do último formulário de cada assunto
respostas_extraidas as (
    select distinct
        f.id_usuario,
        f.id_unidade,
        mapa.coluna,
        trim(c.valor) as valor
    from ultimos_formularios as f
    cross join unnest(f.campos) as c
    inner join
        unnest([
            {% for assunto, spec in formularios_creas.items() %}
                {% set outer_last = loop.last %}
                {% for rotulo, coluna in spec.campos %}
                    struct('{{ assunto }}' as assunto, '{{ rotulo }}' as rotulo, '{{ coluna }}' as coluna){% if not (outer_last and loop.last) %},{% endif %}
                {% endfor %}
            {% endfor %}
        ]) as mapa
        on
            f.assunto = mapa.assunto
            and lower(trim(c.label)) = lower(trim(mapa.rotulo))
    where nullif(trim(c.valor), '') is not null
),

respostas_pivotadas as (
    select
        id_usuario,
        id_unidade,
        {% for spec in formularios_creas.values() %}
            {% set outer_last = loop.last %}
            {% for _, coluna in spec.campos %}
                string_agg(if(coluna = '{{ coluna }}', valor, null), ', ' order by valor) as {{ coluna }}{% if not (outer_last and loop.last) %},{% endif %}
            {% endfor %}
        {% endfor %}
    from respostas_extraidas
    group by id_usuario, id_unidade
),

-- 5. Montagem final: perfil CREAS por unidade e agregação por cidadão
perfil_por_unidade as (
    select
        e.id_usuario,
        e.id_unidade,
        struct(
            {% for assunto, spec in formularios_creas.items() %}
                f_{{ assunto }}.data_ocorrencia as {{ assunto }}_data_ocorrencia,
                f_{{ assunto }}.data_evolucao as {{ assunto }}_data_registro,
                f_{{ assunto }}.id_unidade as {{ assunto }}_id_unidade,
                f_{{ assunto }}.nome_unidade as {{ assunto }}_nome_unidade,
                f_{{ assunto }}.observacoes as {{ assunto }}_observacoes,
                {% for _, coluna in spec.campos %}
                    r.{{ coluna }},
                {% endfor %}
            {% endfor %}
            passo.passo_a_passo_ultima_unidade,
            passo.passo_a_passo_ultima_atividade,
            passo.passo_a_passo_ultima_data,
            passo.passo_a_passo_ultima_hora,
            paefi.id_unidade as paefi_id_unidade,
            paefi.paefi_nome_unidade,
            paefi.paefi_data_inclusao,
            paefi.paefi_data_desligamento
        ) as creas
    from escopo_unidade as e
    left join respostas_pivotadas as r
        on
            e.id_usuario = r.id_usuario
            and coalesce(e.id_unidade, -1) = coalesce(r.id_unidade, -1)
    {% for assunto in formularios_creas %}
        left join ultimos_formularios as f_{{ assunto }}
            on
                e.id_usuario = f_{{ assunto }}.id_usuario
                and coalesce(e.id_unidade, -1) = coalesce(f_{{ assunto }}.id_unidade, -1)
                and f_{{ assunto }}.assunto = '{{ assunto }}'
    {% endfor %}
    left join ultima_participacao as passo
        on
            e.id_usuario = passo.id_usuario
            and coalesce(e.id_unidade, -1) = coalesce(passo.id_unidade, -1)
    left join paefi_por_unidade as paefi
        on
            e.id_usuario = paefi.id_usuario
            and coalesce(e.id_unidade, -1) = coalesce(paefi.id_unidade, -1)
),

registros_por_usuario as (
    select
        id_usuario,
        array_agg(struct(id_unidade, creas) order by id_unidade) as registros
    from perfil_por_unidade
    group by id_usuario
)

select
    cast(g.id_usuario as string) as id_usuario,
    g as perfil_geral,
    coalesce(r.registros, []) as registros
from perfil_geral as g
left join registros_por_usuario as r on g.id_usuario = r.id_usuario
