{% macro classificar_atendimentos_prontuario(atendimentos, ids_recepcao) %}
{% set cbos_recepcao = [
    'Administrador', 'Articulador Comunitário', 'Assistente administrativo',
    'Educador social', 'Orientador social', 'Recepcionista'
] %}
{% set cbos_tecnicos = ['Advogado', 'Assistente social', 'Pedagogo', 'Psicólogo'] %}
{% set cbos_normalizados = cbos_recepcao + cbos_tecnicos + ['Entrevistador social', 'Nutricionista', 'Tutor'] %}
array(
    select as struct atendimento.* replace (
        (
            select case
                when countif(p.classificacao_atendimento = 'Atendimento Recepção') > 0 then 'Atendimento Recepção'
                when countif(p.classificacao_atendimento = 'Atendimento Técnico') > 0 then 'Atendimento Técnico'
                else 'Outros Atendimentos'
            end
            from unnest(classificados.profissionais) as p
        ) as classificacao_atendimento,
        classificados.profissionais as profissionais
    )
    from unnest({{ atendimentos }}) as atendimento with offset as pos_atendimento
    cross join unnest([struct(
        array(
            select as struct profissional.* replace (
                cbo.normalizado as cbo_principal_descricao,
                cbo.normalizado as profissional_cbo,
                case
                    when atendimento.tipo_atendimento_descricao like '%Recepção%'
                        then 'Atendimento Recepção'
                    when atendimento.tipo_atendimento_descricao like '%Tutor%'
                        or atendimento.tipo_atendimento_descricao like '%Busca Ativa%'
                        then 'Outros Atendimentos'
                    when profissional.id_profissional in unnest({{ ids_recepcao }})
                        or (
                            atendimento.tipo_atendimento_descricao like '%CadÚnico%'
                            and cbo.normalizado in ('{{ cbos_recepcao | join("', '") }}')
                        )
                        then 'Atendimento Recepção'
                    when cbo.normalizado in ('{{ cbos_tecnicos | join("', '") }}')
                        then 'Atendimento Técnico'
                    else 'Outros Atendimentos'
                end as classificacao_atendimento
            )
            from unnest(atendimento.profissionais) as profissional with offset as pos_profissional
            cross join unnest([struct(
                case
                    when starts_with(lower(trim(profissional.cbo_principal_descricao)), 'assistente admnistrativo')
                        then 'Assistente administrativo'
                    {% for cbo in cbos_normalizados %}
                        when starts_with(lower(trim(profissional.cbo_principal_descricao)), '{{ cbo | lower }}')
                            then '{{ cbo }}'
                    {% endfor %}
                    else profissional.cbo_principal_descricao
                end as normalizado
            )]) as cbo
            order by pos_profissional
        ) as profissionais
    )]) as classificados
    order by pos_atendimento
)
{% endmacro %}
