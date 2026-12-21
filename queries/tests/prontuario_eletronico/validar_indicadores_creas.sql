-- Os campos derivados seguem o grão da mart e a tipologia da unidade da linha.
select p.id_usuario_unidade
from {{ ref('prontuario_eletronico') }} as p
left join {{ ref('dim_unidades') }} as u on safe_cast(p.id_unidade as int64) = u.id_unidade
where
    (u.tipo_unidade is not distinct from 'CREAS') is distinct from (p.creas.mes_referencia is not null)
    or p.creas.mes_referencia != date_trunc(p.creas.mes_referencia, month)
    or exists (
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
    or exists (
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
    or p.creas.quantidade_atendimentos_tecnicos is distinct from (
        p.creas.quantidade_atendimentos_individualizados
        + p.creas.quantidade_visitas_domiciliares
        + p.creas.quantidade_participacoes_grupo
    )
    or (
        (p.creas.flag_mse_cumprimento_la = 'Sim' or p.creas.flag_mse_cumprimento_psc = 'Sim')
        and p.creas.flag_mse_acompanhamento is distinct from 'Sim'
    )
