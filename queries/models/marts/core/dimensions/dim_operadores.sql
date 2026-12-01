{{ config(
    materialized = 'table',
    schema = 'core',
    tags = ['daily']
) }}

with operadores as (
    select * from {{ ref('int_operadores') }}
),

profissionais as (
    select * from {{ ref('int_profissionais') }}
)

-- ST06: mantém a ordem de colunas do contrato atual (nome_operador e eixos).
select  -- noqa: ST06
    ope.login_operadores,
    ope.id_login,
    upper(ope.nome_operador) as nome_operador,
    ope.email,
    ope.cpf,
    ope.nivel_conta,
    ope.perfil_acesso,
    ope.tipo_acesso_codigo,
    ope.status_conta_codigo,
    case ope.status_conta_codigo
        when '0' then 'Inativo'
        when '1' then 'Ativo'
        when '2' then 'Trocar senha'
        when '3' then 'Bloqueado'
        when '4' then 'Atualizar cadastro'
        when '5' then 'Aceitar Termo de Uso'
        else 'Não informado'
    end as status_conta,
    ope.data_cadastro,
    ope.data_ultimo_acesso,
    ope.dias_ultimo_acesso,
    ope.id_unidade,
    ope.nome_unidade,
    ope.cas,
    ope.esfera,
    ope.email_unidade,
    ope.email_filtro,
    case
        when ope.flag_unidade_ativa = true then 'Sim'
        when ope.flag_unidade_ativa = false then 'Não'
    end as flag_unidade_ativa,
    ope.id_tipo_unidade,
    ope.nome_tipo,
    ope.classe,
    ope.tipo_unidade,
    ope.flag_eixo_adulto,
    ope.flag_eixo_familia,
    ope.flag_eixo_idoso,
    coalesce(array_to_string([
        if(ope.flag_eixo_adulto = 'Sim', 'Eixo Adulto', null),
        if(ope.flag_eixo_familia = 'Sim', 'Eixo Família', null),
        if(ope.flag_eixo_idoso = 'Sim', 'Eixo Idoso', null)
    ], '; '), '') as eixos,
    p.id_profissional,
    p.flag_sem_conta,
    p.telefone,
    case
        when p.flag_ativo = 'S' then 'Sim'
        when p.flag_ativo = 'N' then 'Não'
    end as flag_ativo,
    p.flag_ativo as flag_ativo_codigo,
    p.qtde_cbos,
    p.codigos_cbo,
    p.descricoes_cbo,
    p.flag_multi_cbo,
    p.cbo_principal_codigo,
    p.cbo_principal_descricao,
    p.id_perfil_acesso,
    p.perfil_acesso_nome
from operadores as ope
left join profissionais as p on ope.id_login = p.id_login
