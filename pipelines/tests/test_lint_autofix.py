"""Testes unitários e de integração do script `.github/scripts/lint_autofix.py`."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / ".github" / "scripts" / "lint_autofix.py"

_spec = importlib.util.spec_from_file_location("lint_autofix", SCRIPT_PATH)
assert _spec is not None and _spec.loader is not None
lint_autofix = importlib.util.module_from_spec(_spec)
sys.modules["lint_autofix"] = lint_autofix
_spec.loader.exec_module(lint_autofix)


def _git_bin() -> str:
    resolved = shutil.which("git")
    assert resolved is not None
    return resolved


def _find_ruff_cmd() -> str | None:
    ruff_bin = shutil.which("ruff")
    if ruff_bin:
        return ruff_bin
    uvx_bin = shutil.which("uvx")
    if uvx_bin:
        probe = subprocess.run(  # noqa: S603 - executável resolvido via shutil.which
            [uvx_bin, "--offline", "ruff", "--version"],
            capture_output=True,
            text=True,
            check=False,
        )
        if probe.returncode == 0:
            return f"{uvx_bin} --offline ruff"
    probe_mod = subprocess.run(  # noqa: S603 - sys.executable confiável
        [sys.executable, "-m", "ruff", "--version"],
        capture_output=True,
        text=True,
        check=False,
    )
    if probe_mod.returncode == 0:
        return f"{sys.executable} -m ruff"
    return None


def _run_git(repo: Path, *args: str) -> str:
    proc = subprocess.run(  # noqa: S603 - executável git resolvido via shutil.which
        [_git_bin(), *args],
        cwd=repo,
        check=True,
        text=True,
        capture_output=True,
    )
    return proc.stdout.strip()


def _init_git_repo(tmp_path: Path) -> Path:
    _run_git(tmp_path, "init", "-b", "main")
    _run_git(tmp_path, "config", "user.name", "Test User")
    _run_git(tmp_path, "config", "user.email", "test@example.com")
    # Copia configs reais de lint do repositório para fidelidade máxima
    shutil.copy(REPO_ROOT / "pyproject.toml", tmp_path / "pyproject.toml")
    shutil.copy(REPO_ROOT / ".sqlfluff", tmp_path / ".sqlfluff")
    (tmp_path / "queries" / "macros").mkdir(parents=True, exist_ok=True)
    (tmp_path / "queries" / "sqlfluff_libs").mkdir(parents=True, exist_ok=True)
    return tmp_path


def _git_commit_all(repo: Path, message: str) -> str:
    _run_git(repo, "add", "-A")
    _run_git(repo, "commit", "-m", message)
    return _run_git(repo, "rev-parse", "HEAD")


# ---------------------------------------------------------------------------
# Testes unitários puros
# ---------------------------------------------------------------------------


def test_parse_changed_lines_from_diff() -> None:
    diff = (
        "diff --git a/foo.py b/foo.py\n"
        "--- a/foo.py\n"
        "+++ b/foo.py\n"
        "@@ -2 +2 @@\n"
        "-old\n"
        "+new\n"
        "@@ -10,3 +10,0 @@\n"
        "-deleted1\n"
        "-deleted2\n"
        "-deleted3\n"
        "@@ -20,0 +18,3 @@\n"
        "+a\n"
        "+b\n"
        "+c\n"
    )
    assert lint_autofix.parse_changed_lines_from_diff(diff) == {2, 18, 19, 20}


def test_line_col_to_offset_utf8_and_eof() -> None:
    text = 'nome = "ação"\nx = 1\n'
    # Linha 1: 1:'n'..8:'"', 9:'a', 10:'ç', 11:'ã', 12:'o', 13:'"', 14:'\n'
    assert text[lint_autofix.line_col_to_offset(text, 1, 10)] == "ç"
    assert text[lint_autofix.line_col_to_offset(text, 2, 1)] == "x"
    assert lint_autofix.line_col_to_offset(text, 3, 1) == len(text)


def test_select_non_overlapping_fix_groups_is_atomic() -> None:
    edit_cls = lint_autofix.TextEdit
    groups = [
        ("R1", [edit_cls(2, 5, "abc"), edit_cls(10, 12, "xy")]),
        # Conflita apenas no segundo edit -> grupo inteiro deve ser ignorado
        ("R2", [edit_cls(6, 7, "z"), edit_cls(11, 13, "w")]),
        # Sem conflito -> aceito
        ("R3", [edit_cls(20, 20, " ")]),
    ]
    edits, codes = lint_autofix.select_non_overlapping_fix_groups(groups)
    assert codes == ["R1", "R3"]
    assert edits == [
        edit_cls(2, 5, "abc"),
        edit_cls(10, 12, "xy"),
        edit_cls(20, 20, " "),
    ]


def test_apply_text_edits_handles_utf8_and_inserts() -> None:
    edit_cls = lint_autofix.TextEdit
    text = "ação  =1"
    # Troca '  ' por ' ' e insere ' ' após '='
    updated = lint_autofix.apply_text_edits(
        text, [edit_cls(4, 6, " "), edit_cls(7, 7, " ")]
    )
    assert updated == "ação = 1"


def test_effective_line_span_handles_exclusive_next_line_col1() -> None:
    # Deletar linha 5 inteira vai de (5, 1) até (6, 1) -> só toca linha 5
    assert list(lint_autofix.effective_line_span(5, 6, 1)) == [5]
    # Editar até linha 6 col 4 toca linhas 5 e 6
    assert list(lint_autofix.effective_line_span(5, 6, 4)) == [5, 6]


# ---------------------------------------------------------------------------
# Testes de integração reais (Ruff + SQLFluff em repositório git temporário)
# ---------------------------------------------------------------------------


def test_integration_ruff_diff_only_preserves_legacy_and_fixes_pr_lines(
    tmp_path: Path,
) -> None:
    ruff_cmd = _find_ruff_cmd()
    if ruff_cmd is None:
        pytest.skip("ruff não disponível no ambiente")

    repo = _init_git_repo(tmp_path)
    py_file = repo / "pipelines" / "sample.py"
    py_file.parent.mkdir(parents=True, exist_ok=True)

    # Commit base com dívida legada nas linhas 1-2 (import não usado + trailing space)
    base_content = (
        "import math\n"
        'legado = "ação"   \n'
        "def ok():\n"
        "    return 1\n"
    )
    py_file.write_text(base_content, encoding="utf-8")
    base_sha = _git_commit_all(repo, "base")

    # PR adiciona linhas novas no final:
    # - W291 (trailing whitespace, fix seguro)
    # - E711 (`== None`, fix marcado como unsafe pelo Ruff -> não deve aplicar)
    # - F821 (nome indefinido -> não fixável, deve aparecer em remaining)
    pr_content = (
        base_content
        + "\n"
        + "def nova_funcao(valor):\n"
        + '    texto = "ação"   \n'
        + "    if valor == None:\n"
        + "        return texto, variavel_inexistente\n"
        + "    return texto\n"
    )
    py_file.write_text(pr_content, encoding="utf-8")
    _git_commit_all(repo, "pr change")

    report_path = tmp_path / "report.json"
    rc = lint_autofix.main(
        [
            "--base-sha",
            base_sha,
            "--repo-root",
            str(repo),
            "--ruff-cmd",
            ruff_cmd,
            "--report-json",
            str(report_path),
        ]
    )
    assert rc == 0

    result_text = py_file.read_text(encoding="utf-8")
    lines = result_text.splitlines()
    # Dívida legada nas linhas 1-2 preservada intacta!
    assert lines[0] == "import math"
    assert lines[1] == 'legado = "ação"   '
    # Linha do PR com W291 corrigida!
    assert lines[6] == '    texto = "ação"'
    # Fix unsafe (E711) NÃO aplicado automaticamente!
    assert lines[7] == "    if valor == None:"
    # Sintaxe Python válida
    compile(result_text, str(py_file), "exec")

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["fixed_files"] == ["pipelines/sample.py"]
    rem_codes = {
        v["code"] for v in report["results"][0]["remaining_violations"]
    }
    assert "W291" not in rem_codes
    assert "E711" in rem_codes
    assert "F821" in rem_codes


def test_integration_ruff_i001_sorts_imports_atomically_without_losing_imports(
    tmp_path: Path,
) -> None:
    ruff_cmd = _find_ruff_cmd()
    if ruff_cmd is None:
        pytest.skip("ruff não disponível no ambiente")

    repo = _init_git_repo(tmp_path)
    py_file = repo / "pipelines" / "imports_mod.py"
    py_file.parent.mkdir(parents=True, exist_ok=True)
    py_file.write_text("import os\n\nprint(os)\n", encoding="utf-8")
    base_sha = _git_commit_all(repo, "base")

    # PR reescreve bloco de imports fora de ordem (tocando linha 1 -> I001 no diff)
    py_file.write_text(
        "import sys\nimport os\nimport json\n\nprint(os, sys, json)\n",
        encoding="utf-8",
    )
    _git_commit_all(repo, "pr unsorted imports")

    rc = lint_autofix.main(
        [
            "--base-sha",
            base_sha,
            "--repo-root",
            str(repo),
            "--ruff-cmd",
            ruff_cmd,
        ]
    )
    assert rc == 0

    result_text = py_file.read_text(encoding="utf-8")
    assert result_text.startswith("import json\nimport os\nimport sys\n")
    compile(result_text, str(py_file), "exec")


def test_integration_sqlfluff_diff_only_preserves_legacy_and_jinja(
    tmp_path: Path,
) -> None:
    if shutil.which("sqlfluff") is None:
        pytest.skip("sqlfluff não disponível no ambiente")

    repo = _init_git_repo(tmp_path)
    sql_file = repo / "queries" / "models" / "exemplo.sql"
    sql_file.parent.mkdir(parents=True, exist_ok=True)

    # Commit base com dívida legada na linha 1 (espaços extras em SELECT   id)
    base_sql = (
        "SELECT   id,\n"
        "    nome\n"
        "FROM {{ ref('tabela_base') }}\n"
    )
    sql_file.write_text(base_sql, encoding="utf-8")
    base_sha = _git_commit_all(repo, "base sql")

    # PR adiciona filtro mal formatado no final com acentuação UTF-8
    pr_sql = base_sql + "WHERE  nome='ação'   AND   id=1\n"
    sql_file.write_text(pr_sql, encoding="utf-8")
    _git_commit_all(repo, "pr sql")

    report_path = tmp_path / "sql-report.json"
    rc = lint_autofix.main(
        [
            "--base-sha",
            base_sha,
            "--repo-root",
            str(repo),
            "--sqlfluff-cmd",
            "sqlfluff",
            "--report-json",
            str(report_path),
        ]
    )
    assert rc == 0

    result_sql = sql_file.read_text(encoding="utf-8")
    lines = result_sql.splitlines()
    # Dívida legada na linha 1 preservada intacta!
    assert lines[0] == "SELECT   id,"
    # Jinja preservado intacto!
    assert "{{ ref('tabela_base') }}" in result_sql
    # Linha alterada pelo PR corrigida!
    assert "WHERE nome = 'ação' AND id = 1" in result_sql
    # .sqlfluffignore temporário limpo após execução
    assert not (repo / ".sqlfluffignore").exists()

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["fixed_files"] == ["queries/models/exemplo.sql"]
    assert report["remaining_violations_count"] == 0


def test_integration_sqlfluff_multipass_chained_rules(tmp_path: Path) -> None:
    if shutil.which("sqlfluff") is None:
        pytest.skip("sqlfluff não disponível no ambiente")

    repo = _init_git_repo(tmp_path)
    sql_file = repo / "queries" / "models" / "multipass.sql"
    sql_file.parent.mkdir(parents=True, exist_ok=True)

    # Última linha tem dívida legada (espaços extras em WHERE   legado=1)
    base_sql = (
        "SELECT\n"
        "    x\n"
        "FROM tbl\n"
        "WHERE   legado=1\n"
    )
    sql_file.write_text(base_sql, encoding="utf-8")
    base_sha = _git_commit_all(repo, "base multipass")

    # PR muda apenas linha 1-2 para SELECT a,b (exige LT09 + LT02 em múltiplos passes)
    pr_sql = (
        "SELECT a,b\n"
        "FROM tbl\n"
        "WHERE   legado=1\n"
    )
    sql_file.write_text(pr_sql, encoding="utf-8")
    _git_commit_all(repo, "pr multipass")

    report_path = tmp_path / "multipass-report.json"
    rc = lint_autofix.main(
        [
            "--base-sha",
            base_sha,
            "--repo-root",
            str(repo),
            "--sqlfluff-cmd",
            "sqlfluff",
            "--report-json",
            str(report_path),
        ]
    )
    assert rc == 0

    result_sql = sql_file.read_text(encoding="utf-8")
    # Dívida legada na última linha preservada!
    assert result_sql.endswith("WHERE   legado=1\n")
    # SELECT a,b foi quebrado e indentado em múltiplos passes sem sobrar violações
    assert "SELECT\n    a,\n    b\n" in result_sql

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["remaining_violations_count"] == 0
    assert report["results"][0]["passes"] >= 2


def test_integration_dry_run_does_not_modify_files_and_ignores_macros(
    tmp_path: Path,
) -> None:
    ruff_cmd = _find_ruff_cmd()
    if ruff_cmd is None:
        pytest.skip("ruff não disponível no ambiente")

    repo = _init_git_repo(tmp_path)
    py_file = repo / "pipelines" / "dry.py"
    py_file.parent.mkdir(parents=True, exist_ok=True)
    py_file.write_text("x = 1\n", encoding="utf-8")

    macro_file = repo / "queries" / "macros" / "m.sql"
    macro_file.write_text("SELECT   1\n", encoding="utf-8")
    base_sha = _git_commit_all(repo, "base")

    dirty_py = "x = 1   \n"
    py_file.write_text(dirty_py, encoding="utf-8")
    macro_file.write_text("SELECT   2\n", encoding="utf-8")
    _git_commit_all(repo, "pr")

    report_path = tmp_path / "dry-report.json"
    rc = lint_autofix.main(
        [
            "--base-sha",
            base_sha,
            "--repo-root",
            str(repo),
            "--ruff-cmd",
            ruff_cmd,
            "--dry-run",
            "--report-json",
            str(report_path),
        ]
    )
    assert rc == 0
    # Em dry-run, arquivo no disco permanece inalterado
    assert py_file.read_text(encoding="utf-8") == dirty_py
    # Macro ignorada conforme ci-lint.yaml
    assert macro_file.read_text(encoding="utf-8") == "SELECT   2\n"

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["dry_run"] is True
    assert report["fixed_files"] == ["pipelines/dry.py"]
    assert report["checked_files_count"] == 1
