-- Camada Raw: Substâncias psicoativas declaradas pelos usuários (Perfil Individual)
select
    dp.seqpac as id_usuario,
    dp.seqdroga as id_droga,
    d.descdroga as descricao_droga,
    d.dscdrogadet as categoria_droga
from {{ source('brutos_acolherio_staging', 'gh_drogaspacientes') }} as dp
inner join {{ source('brutos_acolherio_staging', 'gh_drogas') }} as d
    on dp.seqdroga = d.seqdroga
