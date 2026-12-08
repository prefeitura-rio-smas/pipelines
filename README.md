# 🚀 Onboarding: Projetos de Dados (dbt + Prefect)
> Guia direto para configurar seu ambiente e rodar as pipelines e modelos dbt do projeto **rj-smas**.

---

## 📍 Onde rodar seu ambiente

| Opção | Descrição |
|-------|-----------|
| **Ambiente gerenciado da org** (recomendado) | VS Code na nuvem com Python, dbt e extensões já prontos. **Fale com a equipe de Dados para solicitar acesso.** |
| **Sua VPS ou máquina local** | Siga os pré-requisitos e a instalação passo-a-passo abaixo. |

Em qualquer uma das opções o fluxo é o mesmo: instalar `uv` e o Google Cloud SDK, rodar `uv sync` e autenticar. No ambiente gerenciado, `uv sync` e as extensões já vêm prontos — pule direto para a [autenticação](#-autenticação-uma-única-vez).

---

## 🛠️ Pré-requisitos

| Ferramenta | Observações |
|------------|-------------|
| **Git** | Windows: baixe o instalador em https://git-scm.com/downloads/win |
| **uv** | Gerencia Python 3.13 e as versões das libs (instalação abaixo) |
| **Google Cloud SDK** | Usado na autenticação do dbt (instalação abaixo) |

> **Clone o repositório**
> ```bash
> git clone https://github.com/prefeitura-rio-smas/pipelines.git
> cd pipelines
> ```

---

## ⚙️ Instalação passo-a-passo

### 1 - Instalar o `uv`

**Windows (PowerShell):**

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

**Linux/macOS:**

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### 2 - Instalar o Google Cloud SDK (Windows sem admin)

No Windows sem acesso administrativo, use a instalação isolada na sua pasta de usuário (PowerShell):

```powershell
# 1. Baixar o instalador (ZIP)
curl.exe -L "https://dl.google.com/dl/cloudsdk/channels/rapid/google-cloud-sdk-windows-x86_64-bundled-python.zip" -o "$env:USERPROFILE\gcloud.zip"

# 2. Extrair na sua pasta de usuário
Expand-Archive -Path "$env:USERPROFILE\gcloud.zip" -DestinationPath "$env:USERPROFILE" -Force

# 3. Instalar (aceite 'Y' em todas as perguntas, especialmente para o PATH)
& "$env:USERPROFILE\google-cloud-sdk\install.bat"
```

Após terminar, **feche e abra o VS Code** para reconhecer os novos comandos. Em Linux/macOS, siga o instalador oficial: https://cloud.google.com/sdk/docs/install

### 3 - Sincronizar o ambiente

Na pasta raiz do projeto:

```bash
uv sync
```

Cria a venv `.venv/` com Python 3.13 e todas as dependências (dbt, Prefect etc.).

### 4 - Configurar o editor

1. Abra a pasta do projeto no seu editor.
2. Selecione o interpretador da pasta **`.venv/`** — no VS Code: `Ctrl + Shift + P` → `Python: Select Interpreter` (geralmente é escolhido automaticamente).

---

## 🔐 Autenticação (uma única vez)

No desenvolvimento você usa sua **conta pessoal do Google** (OAuth):

```bash
gcloud auth application-default login --project rj-smas-dev
```

*(O `--project` evita erros de cota e permissão durante o dbt.)*

**Valide a conexão:**

```bash
dbt debug --project-dir queries --profiles-dir queries
```

Se aparecer **"All checks passed!"**, você está pronto! 🚀

---

## 💡 Dicas

1. Use a extensão [Power User for dbt](https://marketplace.visualstudio.com/items?itemName=innoverio.vscode-dbt-power-user) no VS Code para ter uma interface gráfica do dbt (autocomplete, lineage, health checks).
2. Prefira `uv run dbt ...` se o comando `dbt` não for encontrado no terminal.

---

## 🏗️ Fluxo de trabalho

### Modelos dbt

```bash
# Rodar todos os modelos da pasta pic
dbt run --select pic --project-dir queries --profiles-dir queries

# Rodar testes
dbt test --project-dir queries --profiles-dir queries
```

### Pipelines (Prefect)

As pipelines ficam na pasta `pipelines/`. Para rodar ou testar localmente, garanta que a venv `.venv` está ativada no terminal.

---

## ⚠️ Solução de problemas

- **Erro de autenticação** — o token expirou: rode o `gcloud auth application-default login` novamente.
- **`dbt: command not found`** — use `uv run dbt ...` ou ative a venv (`.venv/bin/activate`).

---

## 🤝 Contato

Qualquer dúvida, erro, crítica ou sugestão: **fale com a equipe de Dados**.
