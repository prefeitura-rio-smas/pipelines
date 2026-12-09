# 🚀 Pipelines SMAS — dbt + Prefect

> Modelagem de dados da **SMAS** com **dbt** (medallion) e orquestração via **Prefect**.

## 🧑‍💻 Ambiente de desenvolvimento

O acesso é pelo **Coder** em [coder.rj-smas.org](https://coder.rj-smas.org). Para liberar sua área, fale com a **Equipe de Dados SMAS**.

## 🛠️ Setup local

Pré-requisitos: [uv](https://docs.astral.sh/uv/) 0.12.x. O Python 3.13 é instalado pelo `uv` conforme o `.python-version`.

```bash
git clone https://github.com/prefeitura-rio-smas/pipelines.git
cd pipelines
uv sync --all-extras
gcloud auth application-default login --project rj-smas-dev
uv run dbt deps --project-dir queries --profiles-dir queries
uv run dbt debug --project-dir queries --profiles-dir queries
```

O profile `dev` usa OAuth e aponta para `rj-smas-dev`. O target `prod` é exclusivo de CI/Prefect.

## 🏗️ dbt

```bash
# build completo
uv run dbt build --project-dir queries --profiles-dir queries

# um modelo ou domínio (com dependências)
uv run dbt build --project-dir queries --profiles-dir queries --select nome_do_modelo
uv run dbt build --project-dir queries --profiles-dir queries --select raw.cadunico+

# documentação
uv run dbt docs generate --project-dir queries --profiles-dir queries
uv run dbt docs serve --project-dir queries --profiles-dir queries
```

Camadas em `queries/models/`: `raw/` → `intermediate/` → `marts/`. Detalhes em [`queries/ARCHITECTURE.md`](queries/ARCHITECTURE.md).

## 🔄 Pipelines e Prefect

Os flows ficam em `pipelines/` e os deployments em [`prefect.yaml`](prefect.yaml). Em produção eles rodam em containers no work pool `docker-pool`.

## ✅ CI

- **dbt/Recce** (`ci-recce.yaml`): PRs que alteram modelos rodam `state:modified+` em `rj-smas-dev.ci_<PR>__<SHA>` com `--defer` e enviam o resultado ao Recce Cloud. O dataset é removido ao fechar o PR.
- **Qualidade**: `ci-lint` (Ruff/SQLFluff), `ci-tests` (Pytest) e `ci-dbt` (`dbt parse`).
- **Recce é só no CI** — não há script local.

## 🤝 Contribuindo

1. Branch a partir da `main`: `feat/<descrição>` ou `fix/<issue>`.
2. Commits semânticos: `feat:`, `fix:`, `refactor:`, `docs:`, `test:`, `chore:`.
3. Rode os checks locais: `uv run dbt build ...`, `uv run ruff check .`, `uv run pytest`.
4. Abra o PR com contexto e solução; se alterou modelos, confira o Recce.
5. Nunca commite credenciais (`.env`, chaves, senhas).
