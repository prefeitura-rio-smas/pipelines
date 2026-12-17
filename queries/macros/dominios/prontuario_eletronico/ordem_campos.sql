{% macro campos_pai_atendimento_social_centro_pop(origem) %}
{{ origem }}.unidades_atendimento,
{{ origem }}.possui_registro_pai,
{{ origem }}.data_ocorrencia_pai,
{{ origem }}.origem_data_ocorrencia_pai,
{{ origem }}.situacao_data_ocorrencia_pai,
{{ origem }}.data_registro_pai,
{{ origem }}.data_resposta_pai,
{{ origem }}.data_inclusao_pai,
{{ origem }}.data_inclusao_pai_informada,
{{ origem }}.flag_incluido_acompanhamento_pai,
{{ origem }}.flag_empregabilidade_imediata,
{{ origem }}.capacidade_habilidades,
{{ origem }}.flag_interesse_curso,
{{ origem }}.demandas_pai,
{{ origem }}.encaminhamentos_pai,
{{ origem }}.observacoes_pai,
{{ origem }}.data_ocorrencia_atendimento_social,
{{ origem }}.origem_data_ocorrencia_atendimento_social,
{{ origem }}.situacao_data_ocorrencia_atendimento_social,
{{ origem }}.data_registro_atendimento_social,
{{ origem }}.data_resposta_atendimento_social,
{{ origem }}.demandas_atendimento_social,
{{ origem }}.encaminhamentos_atendimento_social,
{{ origem }}.observacoes_atendimento_social
{% endmacro %}

{% macro campos_saude_rua_desligamento_participacao_centro_pop(origem) %}
{{ origem }}.data_ocorrencia_saude,
{{ origem }}.origem_data_ocorrencia_saude,
{{ origem }}.situacao_data_ocorrencia_saude,
{{ origem }}.data_registro_saude,
{{ origem }}.data_resposta_saude,
{{ origem }}.uso_substancias_psicoativas,
{{ origem }}.situacao_saude,
{{ origem }}.local_tratamento,
{{ origem }}.possui_problema_saude,
{{ origem }}.realiza_acompanhamento_saude,
{{ origem }}.observacoes_saude,
{{ origem }}.data_ocorrencia_situacao_rua,
{{ origem }}.origem_data_ocorrencia_situacao_rua,
{{ origem }}.situacao_data_ocorrencia_situacao_rua,
{{ origem }}.data_registro_situacao_rua,
{{ origem }}.data_resposta_situacao_rua,
{{ origem }}.motivo_principal_permanencia_rua,
{{ origem }}.motivo_secundario_permanencia_rua,
{{ origem }}.possui_referencias_familiares,
{{ origem }}.territorio_referencia_familia,
{{ origem }}.possibilidade_reinsercao_familiar,
{{ origem }}.data_ocorrencia_desligamento_pai,
{{ origem }}.origem_data_ocorrencia_desligamento_pai,
{{ origem }}.situacao_data_ocorrencia_desligamento_pai,
{{ origem }}.data_hora_registro_desligamento_pai,
{{ origem }}.data_hora_resposta_desligamento_pai,
{{ origem }}.data_desligamento_pai,
{{ origem }}.data_desligamento_pai_informada,
{{ origem }}.motivo_desligamento_pai,
{{ origem }}.complemento_motivo_desligamento_pai,
{{ origem }}.observacoes_desligamento_pai,
{{ origem }}.ultima_participacao_atividade,
{{ origem }}.ultima_participacao_unidade,
{{ origem }}.ultima_participacao_data,
{{ origem }}.ultima_participacao_hora
{% endmacro %}

{% macro campos_perfil_centro_pop(origem) %}
    {{ campos_pai_atendimento_social_centro_pop(origem) }},
    {{ campos_saude_rua_desligamento_participacao_centro_pop(origem) }}
{% endmacro %}

{% macro campos_perfil_creas(origem) %}
{{ origem }}.mse_data_inclusao,
{{ origem }}.mse_medida_aplicada,
{{ origem }}.mse_status,
{{ origem }}.mse_tipo_ato_infracional,
{{ origem }}.mse_adolescente_em_reinfracao,
{{ origem }}.mse_data_desligamento,
{{ origem }}.mse_motivo_desligamento,
{{ origem }}.peti_data_inclusao,
{{ origem }}.peti_data_desligamento,
{{ origem }}.paefi_data_inclusao,
{{ origem }}.paefi_data_desligamento,
{{ origem }}.paefi_motivo_desligamento,
{{ origem }}.penas_alternativas_data_inicio,
{{ origem }}.penas_alternativas_data_desligamento
{% endmacro %}

{% macro campos_historico_centro_pop(origem) %}
{{ origem }}.mes_referencia,
{{ origem }}.id_unidade,
{{ origem }}.nome_unidade,
{{ origem }}.situacao,
{{ origem }}.data_atualizacao,
{{ origem }}.versao,
{{ origem }}.data_snapshot,
{{ origem }}.id_fechamento,
{{ origem }}.data_carga_fontes,
{{ origem }}.quantidade_atendimentos,
{{ origem }}.quantidade_evolucoes,
{{ origem }}.quantidade_participacoes,
{{ campos_pai_atendimento_social_centro_pop(origem) }},
{{ origem }}.data_ultimo_atend_tecnico_informada,
{{ campos_saude_rua_desligamento_participacao_centro_pop(origem) }},
array(
    select as struct
        item2.id_atendimento,
        item2.id_atendimento_modulo,
        item2.origem_modulo,
        item2.id_familia,
        item2.id_unidade,
        item2.nome_unidade,
        item2.tipo_unidade,
        item2.cas,
        item2.data_atendimento,
        item2.hora_atendimento,
        item2.id_tipo_atendimento,
        item2.tipo_atendimento_descricao,
        item2.tipo_servico,
        item2.classificacao_atendimento,
        item2.elegivel_indicador,
        array(
            select as struct
                item3.id_profissional,
                item3.nome_profissional,
                item3.id_familia_referencia,
                item3.id_atendimento_legado,
                item3.codigos_cbo,
                item3.descricoes_cbo,
                item3.cbo_principal_codigo,
                item3.cbo_principal_descricao,
                item3.profissional_cbo,
                item3.classificacao_atendimento,
                item3.nome_atendimento
            from unnest(item2.profissionais) as item3 with offset as posicao
            order by posicao
        ) as profissionais,
        item2.cadastrante,
        item2.data_cadastro_atendimento,
        item2.data_particao,
        item2.email_unidade,
        item2.email_cas
    from unnest({{ origem }}.atendimentos) as item2 with offset as posicao
    order by posicao
) as atendimentos,
array(
    select as struct
        item2.id_evolucao,
        item2.id_evolucao_modulo,
        item2.origem_modulo,
        item2.id_familia,
        item2.codigo_abrangencia,
        item2.id_atividade,
        item2.id_unidade,
        item2.nome_unidade,
        item2.data_evolucao,
        item2.data_cancelamento,
        item2.data_evento,
        item2.tipo_evolucao,
        item2.tipo_servico,
        item2.descricao_evolucao,
        item2.nome_atividade,
        item2.id_profissional,
        item2.nome_profissional,
        array(
            select as struct
                item3.titulo_formulario,
                item3.id_evolucao_modulo,
                item3.id_evolucao,
                item3.origem_modulo,
                item3.id_familia,
                item3.codigo_abrangencia,
                item3.id_atividade,
                item3.id_unidade,
                item3.id_profissional,
                item3.nome_profissional,
                item3.nome_atividade,
                item3.data_evolucao,
                item3.data_cancelamento,
                item3.data_ocorrencia,
                item3.origem_data_ocorrencia,
                item3.situacao_data_ocorrencia,
                item3.tipo_evolucao,
                item3.observacoes_html,
                item3.observacoes,
                item3.campos
            from unnest(item2.formularios) as item3 with offset as posicao
            order by posicao
        ) as formularios
    from unnest({{ origem }}.evolucoes) as item2 with offset as posicao
    order by posicao
) as evolucoes,
array(
    select as struct
        item2.id_registro,
        item2.origem,
        item2.tipo_registro,
        item2.abrangencia,
        item2.id_evolucao_modulo,
        item2.titulo_formulario,
        item2.id_unidade,
        item2.nome_unidade,
        item2.data_ocorrencia,
        item2.origem_data_ocorrencia,
        item2.situacao_data_ocorrencia,
        item2.data_registro,
        item2.data_resposta,
        item2.data_evento,
        item2.data_inclusao_pai,
        item2.data_inclusao_informada,
        item2.empregabilidade_imediata,
        item2.capacidade_habilidades,
        item2.interesse_curso,
        item2.demandas,
        item2.encaminhamentos,
        item2.observacoes,
        item2.resultado_acesso,
        item2.resultado_descricao,
        item2.uso_substancias_psicoativas,
        item2.situacao_saude,
        item2.local_tratamento,
        item2.possui_problema_saude,
        item2.realiza_acompanhamento_saude,
        item2.motivo_principal_permanencia_rua,
        item2.motivo_secundario_permanencia_rua,
        item2.possui_referencias_familiares,
        item2.territorio_referencia_familia,
        item2.possibilidade_reinsercao_familiar,
        item2.data_desligamento,
        item2.data_desligamento_informada,
        item2.motivo_desligamento,
        item2.motivo_desligamento_outros,
        item2.id_atividade,
        item2.nome_atividade,
        item2.data_presenca,
        item2.hora_presenca,
        item2.conflitos
    from unnest({{ origem }}.ocorrencias) as item2 with offset as posicao
    order by posicao
) as ocorrencias,
{{ origem }}.procedimentos_mes,
{{ origem }}.encaminhamentos_mes
{% endmacro %}

{% macro tabela_possui_campo(relacao, caminho_campo) %}
    {% if not execute %}
        {{ return(false) }}
    {% endif %}
    {% set existente = adapter.get_relation(
        database=relacao.database,
        schema=relacao.schema,
        identifier=relacao.identifier
    ) %}
    {% if existente is none %}
        {{ return(false) }}
    {% endif %}
    {% set estado = namespace(encontrado=false) %}
    {% for col in adapter.get_columns_in_relation(existente) %}
        {% for campo in col.flatten() %}
            {% if campo.name == caminho_campo %}
                {% set estado.encontrado = true %}
            {% endif %}
        {% endfor %}
    {% endfor %}
    {{ return(estado.encontrado) }}
{% endmacro %}
