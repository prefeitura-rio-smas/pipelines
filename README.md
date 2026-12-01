# 🚀 Onboarding: Projetos de Dados (dbt + Prefect)

Bem-vindo! Este guia vai te ajudar a configurar seu ambiente de desenvolvimento para rodar as pipelines e modelos dbt do projeto **rj-smas**.

## ⚡ Opção rápida: GitHub Codespaces

Abra o repositório no GitHub em **Code → Codespaces**: o ambiente é configurado automaticamente (uv sync + dbt deps). O único passo manual é autenticar:

```bash
gcloud auth application-default login
```

Valide com `dbt debug --project-dir queries --profiles-dir queries` — deve retornar **"All checks passed!"**.

---

*O restante deste guia descreve o fluxo manual (instalação local de uv, gcloud e configuração do editor).*

## 🛠️ 1. Configuração do Ambiente (Modo Simples com `uv`)

Para garantir que todos usem as mesmas versões de Python e dbt sem conflitos, usamos o **[uv](https://docs.astral.sh/uv/)**. 

### Passo A: Instalar o `uv`
Se você ainda não tem o `uv`, execute este comando no seu terminal (**PowerShell**):

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://astral.sh/uv/install.ps1 | iex"
```
*(O parâmetro `-ExecutionPolicy Bypass` garante que a instalação funcione mesmo em máquinas Windows com políticas restritivas).*

### Passo B: Instalar o Google Cloud SDK (Sem Admin)
Se você está no Windows e não tem acesso administrador, execute estes comandos no seu terminal (**PowerShell**) para uma instalação rápida e isolada na sua pasta de usuário:

```powershell
# 1. Baixar o instalador (ZIP)
curl.exe -L "https://dl.google.com/dl/cloudsdk/channels/rapid/google-cloud-sdk-windows-x86_64-bundled-python.zip" -o "$env:USERPROFILE\gcloud.zip"

# 2. Extrair os arquivos na sua pasta de usuário
Expand-Archive -Path "$env:USERPROFILE\gcloud.zip" -DestinationPath "$env:USERPROFILE" -Force

# 3. Rodar o instalador (Aceite 'Y' para todas as perguntas, especialmente para o PATH)
& "$env:USERPROFILE\google-cloud-sdk\install.bat"
```
**Importante:** Após o término, **feche e abra o VS Code** para que os novos comandos sejam reconhecidos pelo Windows.

### Passo C: Sincronizar o Ambiente
Na pasta raiz do projeto, execute:
```bash
uv sync
```
Este comando criará uma pasta `.venv/` com o Python 3.13 e todas as bibliotecas (dbt, etc.) configuradas automaticamente.

### Passo D: Configurar o Editor (VS Code ou outro)
1. Abra a pasta do projeto no seu editor de preferência.
2. Certifique-se de que o editor está usando o interpretador Python localizado na pasta **`.venv/`** que o `uv` criou. No VS Code, isso geralmente acontece automaticamente, mas você pode forçar pressionando `Ctrl + Shift + P` -> `Python: Select Interpreter`.

---

## 🔐 2. Autenticação (Como Logar)

Diferente do ambiente de produção (que usa robôs), aqui no desenvolvimento você usará sua **conta pessoal do Google** (OAuth).

### Passo Único: Login no Terminal
Execute este comando e siga as instruções (abrir link no navegador e logar):

```bash
gcloud auth application-default login --project rj-smas-dev
```
*(O parâmetro `--project` evita erros de cota e permissão durante o uso do dbt).*

### Testando a Conexão
Para ter certeza que o dbt está configurado corretamente, rode:
```bash
dbt debug --project-dir queries --profiles-dir queries
```
Se aparecer **"All checks passed!"**, você está pronto! 🚀

---

## ⚡ 3. Como Desenvolver (Dia a Dia)

### Rodando Modelos dbt
Você pode rodar os modelos dbt manualmente pelo terminal:
```bash
# Exemplo: rodar todos os modelos da pasta pic
dbt run --select pic --project-dir queries --profiles-dir queries
```

### Rodando Pipelines (Prefect)
Nossas pipelines são definidas na pasta `pipelines/`. Para rodar ou testar localmente, certifique-se de que seu ambiente virtual (`.venv`) está ativado.

#### Transformação diária do Prontuário

O deployment usa `dbt build --select +tag:daily`. Em staging, o dbt materializa
`rj-smas-dev.relatorio.prontuario_eletronico`. A publicação consumida em
`rj-smas-dev.abordagem.prontuario_eletronico` recebe a candidata por promoção manual.

Antes da publicação em desenvolvimento, valide a autorização no ambiente isolado
com uma conta de uma única unidade, uma conta sem permissão e uma identidade vazia.
Registre o commit e os resultados da homologação.

Use um identificador novo a cada candidata completa. O exemplo usa o dataset
`rj-smas-dev.ci_prontuario_homologacao_001`.

```bash
dbt build --project-dir queries --profiles-dir queries --target ci \
    --vars '{schema_id: prontuario_homologacao_001}' \
    --select +prontuario_eletronico int_prontuario_atendimentos
```

O Prontuário calcula as participações de forma independente a partir dos modelos
`raw_*` em `int_acolherio_atendimentos`, com desempate determinístico. A consulta
programada legada (`dashboard_acolherio.dev_atendimentos`) não é alterada pelo
repositório; eventuais divergências pontuais entre as duas fontes em classificações
de profissionais com múltiplos CBOs ou vínculos familiares simultâneos decorrem do
`ROW_NUMBER()` sem desempate determinístico na consulta legada, preservando o mesmo
total de atendimentos elegíveis.

Compare os cartões por unidade, mês e e-mail. Após o aceite, promova a candidata
e registre o commit, os IDs dos jobs e o resultado.

```bash
dbt run-operation publicar_prontuario_dev --project-dir queries --profiles-dir queries \
    --target dev --args '{schema_candidata: ci_prontuario_homologacao_001}'
```

A operação compara o schema aninhado e as chaves, cria um snapshot da publicação
anterior com retenção de sete dias e registra a versão da candidata na mesma
transação que reconcilia as linhas. Mantenha cada candidata em um dataset novo
e preserve-a durante a homologação. Uma repetição da mesma versão retorna zero
linhas alteradas. Para ensaiar, passe `schema_destino` com o nome de outro dataset
isolado `ci_prontuario_*`. Para recuperar uma publicação, copie o snapshot
registrado no log para uma nova candidata isolada, confira schema e chaves e
promova-a pela mesma operação.

#### Famílias atendidas

No cartão do Looker, conte os IDs distintos de famílias com uma participação elegível no recorte. A data, a unidade e a classificação são as da participação da própria família. Calcule a contagem distinta no recorte inteiro, pois a mesma família pode aparecer em várias unidades. A consulta abaixo valida a métrica com duas datas inclusivas e a identidade autenticada do visualizador.

```sql
select count(distinct nullif(trim(familia.id_familia), '')) as familias_atendidas
from `rj-smas-dev.abordagem.prontuario_eletronico` as p
cross join unnest(p.familias) as familia
where
    nullif(trim(@email_visualizador), '') is not null
    and lower(trim(@email_visualizador)) in unnest(split(p.email_filtro, ', '))
    and exists (
        select 1
        from unnest(p.atendimentos.registros) as a
        where
            nullif(trim(a.id_familia), '') = nullif(trim(familia.id_familia), '')
            and a.elegivel_indicador = 'Sim'
            and safe_cast(a.data_atendimento_informada as date) between @data_inicial and @data_final
    )
```

Para configurar os dois cartões no Looker Studio, use as consultas de fonte da
[Medallion](queries/operations/sql/looker_prontuario_medallion.sql) e da
[programada](queries/operations/sql/looker_prontuario_programada.sql). Habilite
`DS_USER_EMAIL` na conexão e use `data_de_atendimento` no controle de período.
Configure Famílias Atendidas como contagem distinta de `id_familia` e Outros
Atendimentos como contagem de `id_usuario` com o filtro
`tipo_atendimento = 'Outros Atendimentos'`. Aplique os mesmos filtros de unidade
aos dois cartões. Em Famílias Atendidas na Medallion, use a consulta personalizada
como fonte para que o `id_familia` venha da própria participação no período. Abrir
`familias` e `atendimentos.registros` de forma independente associa famílias a
atendimentos de outras famílias da mesma pessoa na unidade.

#### Planilha Unificada do Centro POP

A fonte da planilha é `prontuario_eletronico`. Use `usuario` para o cadastro atual e `centro_pop.historico_mensal` para o perfil e os eventos da competência. A consulta abaixo abre os atendimentos e mantém seus profissionais aninhados. A integração deve preencher `@email_visualizador` com a identidade autenticada.

```sql
select
    p.id_usuario_unidade,
    p.id_usuario,
    p.id_unidade,
    p.nome_unidade,
    p.usuario,
    mes.* except (id_unidade, nome_unidade, atendimentos, evolucoes, ocorrencias),
    atendimento
from `rj-smas-dev.abordagem.prontuario_eletronico` as p
cross join unnest(p.centro_pop.historico_mensal) as mes
cross join unnest(mes.atendimentos) as atendimento
where
    nullif(trim(@email_visualizador), '') is not null
    and lower(trim(@email_visualizador)) in unnest(split(p.email_filtro, ', '))
```

Conte eventos pela chave `(id_usuario_unidade, id_atendimento_modulo)`. Para oficinas, leia `quantidade_participacoes` uma vez por pessoa, unidade e mês, antes de abrir os atendimentos. Na comparação com a relação anterior, confira também a classificação técnica por CBO, a idade no fechamento, a origem de RG, certidão e NIS e a evidência histórica de saúde.

---

## ⚠️ 4. Solução de Problemas Comuns

*   **Erro de Autenticação**: Seu token pode ter expirado. Rode o `gcloud auth application-default login` novamente.
*   **Erro 'dbt command not found'**: Certifique-se de que o ambiente virtual está ativado no seu terminal ou use `uv run dbt ...`.

---
*Equipe de Dados - RJ SMAS* 
 