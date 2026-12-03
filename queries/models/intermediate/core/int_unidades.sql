-- Camada Intermediate: Entidade Unidades (input da dim_unidades)
-- Grão: 1 linha por unidade. A surrogate key fica na dim_unidades.
with base as (
    select * from {{ ref('raw_unidades') }}
),

tipo as (
    select * from {{ ref('raw_tipos_unidade') }}
),

capacidade as (
    select * from {{ ref('int_capacidade_unidades') }}
),

planilha_email as (
    select
        lower(trim(unidade_atendimento)) as nome_unidade,
        string_agg(email, ', ') as email_planilha
    from {{ ref('raw_sheets_filtro_email_prontuario') }}
    group by 1
),

-- Cadastro de equipamentos (ArcGIS): tempera a unidade do prontuário com o
-- código SIC (ex.: 41546) e o CAS usado na gerência de acessos.
-- O nome difere em abreviações (ex.: 'CRAS PROF. DARCY RIBEIRO' no prontuário
-- vs 'CRAS PROFESSOR DARCY RIBEIRO' no equipamento), daí a normalização e a
-- expansão de 'PROF.' na chave.
equipamentos as (
    select
        codigo_unidade,
        cas,
        upper(tipo_equipamento) like '%CRAS%' as is_cras,
        trim(upper(regexp_replace(
            normalize(coalesce(nome_popular, nome_oficial), nfd), r'\pM', ''
        ))) as nome_norm
    from {{ ref('raw_unidade') }}
),

-- Unidade do prontuário + tempero do cadastro de equipamentos.
-- cas: para CRAS vale o CAS do equipamento (fonte da gerência de acessos);
-- demais tipos mantêm o CAS do prontuário (divergências de URS/Lar ficam fora).
base_enriquecida as (
    select
        b.*,
        eq.codigo_unidade as codigo_sic,
        case
            when eq.is_cras and eq.cas is not null
                then format('%02d', safe_cast(eq.cas as int64))
            else b.cas
        end as cas_ajustado
    from base as b
    left join equipamentos as eq
        on eq.nome_norm = replace(
            trim(upper(regexp_replace(normalize(b.nome_unidade, nfd), r'\pM', ''))),
            'PROF.', 'PROFESSOR'
        )
),

final as (
    -- ST06: mantém a ordem de colunas do contrato atual.
    select  -- noqa: ST06
        b.id_unidade,
        b.nome_unidade,
        b.cas_ajustado as cas,
        b.esfera,
        b.email_unidade,
        concat(
            coalesce(
                case
                    when lower(trim(b.cas_ajustado)) = '10' then 'cas10@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '09' then 'cas9@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '08' then 'cas8@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '07' then 'cas7@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '06' then 'cas6@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '05' then 'cas5@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '04' then 'cas4@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '03' then 'cas3@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '02' then 'cas2@prefeitura.rio'
                    when lower(trim(b.cas_ajustado)) = '01' then 'cas1@prefeitura.rio'
                end,
                ''
            ), ',',
            coalesce(pe.email_planilha, ''), ', ',
            coalesce(b.email_unidade, '')
        ) as email_filtro,
        b.flag_unidade_ativa,
        t.id_tipo_unidade,
        t.nome_tipo,
        t.classe,
        t.descricao_classe,
        case
            when t.nome_tipo is null then 'Não Informado'
            when lower(t.nome_tipo) like 'albergue%' then 'Albergue'
            when lower(t.nome_tipo) like 'central de recepção%' then 'Central de Recepção'
            when lower(t.nome_tipo) like '%cras%' then 'CRAS'
            when lower(t.nome_tipo) like '%creas%' then 'CREAS'
            when lower(t.nome_tipo) like 'centro de ref.espec.popula%' then 'Centro POP'
            when lower(t.nome_tipo) like 'complexo da urs%' then 'URS'
            when lower(t.nome_tipo) like 'urs%' then 'URS'
            when lower(t.nome_tipo) = 'república' then 'República'
            when lower(t.nome_tipo) = 'moradia primeiro' then 'Lares Cariocas'
            when lower(t.nome_tipo) like '%unid.de acolhi.institucional conveniadas%' then 'Conveniada'
            when t.nome_tipo = 'Unid.de Acolhi.Inst.Conv.Pess.Deficiência- Adultos' then 'Conveniada'
            else t.nome_tipo
        end as tipo_unidade,
        cap.total_vagas,
        cap.vagas_disponiveis,
        cap.vagas_bloqueadas,
        cap.vagas_homens,
        cap.vagas_mulheres,
        cap.vagas_neutras,
        cap.leitos_bloqueados_infra,
        cap.leitos_bloqueados_judiciais,
        cap.flag_administra_leitos,
        cap.tipo_publico,
        cap.flag_acessibilidade,
        cap.grau_dependencia,
        cap.abrangencia,
        cap.flag_eixo_adulto,
        cap.flag_eixo_familia,
        cap.flag_eixo_idoso,
        b.codigo_sic
    from base_enriquecida as b
    left join tipo as t on b.id_tipo_unidade = t.id_tipo_unidade
    left join capacidade as cap on b.id_unidade = cap.id_unidade
    left join planilha_email as pe on lower(trim(b.nome_unidade)) = pe.nome_unidade
    where b.nome_unidade not like '%TESTE%'
)

select * from final
