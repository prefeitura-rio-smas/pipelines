-- Fonte dos cartões. Habilitar DS_USER_EMAIL na conexão do Looker Studio.
select  -- noqa: ST06
    safe_cast(data_de_atendimento as date) as data_de_atendimento,
    unidade_atendimento,
    tipo_unidade,
    nome_atendimento_original,
    tipo_atendimento,
    cast(id_usuario as string) as id_usuario,
    nullif(trim(cast(id_familia as string)), '') as id_familia
from `rj-smas-dev.dashboard_acolherio.dev_atendimentos`
where
    tipo_unidade in ('CRAS', 'CREAS', 'CENTRO POP')
    and unidade_atendimento != 'Negado'
    and nullif(trim(@DS_USER_EMAIL), '') is not null
    and exists (
        select 1
        from unnest(split(regexp_replace(email, r'[;\r\n]', ','), ',')) as destinatario
        where lower(trim(destinatario)) = lower(trim(@DS_USER_EMAIL))
    )
