-- Fonte dos cartões. Habilitar DS_USER_EMAIL na conexão do Looker Studio.
select  -- noqa: ST06
    safe_cast(a.data_atendimento_informada as date) as data_de_atendimento,
    p.id_unidade,
    a.nome_unidade as unidade_atendimento,
    a.tipo_unidade,
    a.tipo_atendimento_descricao as nome_atendimento_original,
    a.classificacao_atendimento as tipo_atendimento,
    p.id_usuario,
    (
        select min(nullif(trim(familia.id_familia), ''))
        from unnest(p.familias) as familia
        where nullif(trim(familia.id_familia), '') = nullif(trim(a.id_familia), '')
    ) as id_familia
from `rj-smas-dev.abordagem.prontuario_eletronico` as p
cross join unnest(p.atendimentos.registros) as a
where
    a.elegivel_indicador = 'Sim'
    and nullif(trim(@DS_USER_EMAIL), '') is not null
    and lower(trim(@DS_USER_EMAIL)) in unnest(split(p.email_filtro, ', '))
