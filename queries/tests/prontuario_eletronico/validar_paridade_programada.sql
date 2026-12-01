{{ config(enabled=var('validar_paridade_com_programada', false), tags=['planilha_unificada']) }}

{% set colunas = [
    'modulo', 'cas', 'tipo_unidade', 'unidade_atendimento', 'email_unidade', 'email_cas',
    'seq_atendimento', 'data_de_atendimento', 'hora_de_atendimento_original', 'hora_de_atendimento',
    'id_usuario', 'id_familia', 'nome_usuario', 'documentacao', 'numero_documento', 'endereco',
    'endereco_numero', 'endereco_complemento', 'bairro', 'referencia_ou_comunidade',
    'nome_atendimento_original', 'data_nascimento', 'idade', 'raca_cor', 'sexo', 'profissional_id',
    'profissional', 'profissional_cbo_original', 'profissional_cbo', 'cadastrante',
    'data_cadastro_atendimento', 'tipo_atendimento', 'nome_atendimento', 'idade_faixa',
    'id_atendimento', 'email', 'cbo_unico_rank', 'atendimento_unico_rank', 'projetos_sociais'
] %}

with registros as (
    {% for origem, relacao in [
        ('dbt', ref('int_acolherio_atendimentos')),
        ('programada', source('programada_prontuario', 'dev_atendimentos'))
    ] %}
        select
            '{{ origem }}' as origem,
            to_json_string(struct(
                {% for coluna in colunas %}
                    a.{{ coluna }} as {{ coluna }}{{ ',' if not loop.last }}
                {% endfor %}
            )) as registro
        from {{ relacao }} as a
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

frequencias as (
    select
        registro,
        countif(origem = 'dbt') as dbt,
        countif(origem = 'programada') as programada
    from registros
    group by registro
),

totais as (
    select
        coalesce(sum(dbt), 0) as participacoes_dbt,
        coalesce(sum(programada), 0) as participacoes_programada,
        coalesce(sum(greatest(dbt - programada, 0)), 0) as sem_par_na_programada,
        coalesce(sum(greatest(programada - dbt, 0)), 0) as sem_par_no_dbt
    from frequencias
)

select * from totais
where participacoes_dbt = 0 or sem_par_na_programada != 0 or sem_par_no_dbt != 0
