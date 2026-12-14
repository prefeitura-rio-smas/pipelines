#!/usr/bin/env python3
"""Auto-fix diff-only de lint (Ruff para Python e SQLFluff para SQL).

Aplica correções automáticas seguras APENAS nas violações pertencentes às linhas
alteradas pelo PR (comparadas ao merge-base com `base_sha`), preservando código
legado fora do escopo do PR — alinhado com `.github/workflows/ci-lint.yaml`.

Garantias de segurança:
- Ruff: aplica somente fixes marcados como `applicability == "safe"`.
- SQLFluff: aplica somente fixes cujos edits permanecem dentro das linhas
  alteradas pelo PR e nunca altera tags Jinja (exceto regra `JJ01`).
- Multi-pass com detecção de ciclo e seleção do melhor estado: se um passe
  introduzir erro de sintaxe Python ou erro `PRS`/`TMP` no SQLFluff, ou não
  reduzir o total de violações diff-only, o arquivo volta ao melhor snapshot
  (ou ao conteúdo original).
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
from typing import Iterator

HUNK_HEADER_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
SQLFLUFF_IGNORE_CONTENT = "dbt_packages/\nmacros/\ntarget/\n"
SQL_IGNORED_PREFIXES = (
    "queries/dbt_packages/",
    "queries/macros/",
    "queries/target/",
)
JINJA_MARKERS = ("{{", "}}", "{%", "%}")


@dataclass(frozen=True)
class TextEdit:
    """Substituição de intervalo de caracteres [start, end) em uma string."""

    start: int
    end: int
    content: str


@dataclass(frozen=True)
class ViolationInfo:
    """Resumo serializável de uma violação de lint em linha alterada pelo PR."""

    line: int
    code: str
    message: str


@dataclass
class FileResult:
    """Resultado do processamento de auto-fix para um único arquivo."""

    path: str
    linter: str
    changed: bool = False
    initial_violations: list[ViolationInfo] = field(default_factory=list)
    remaining_violations: list[ViolationInfo] = field(default_factory=list)
    fixed_codes: list[str] = field(default_factory=list)
    passes: int = 0
    warning: str | None = None


def parse_changed_lines_from_diff(diff_output: str) -> set[int]:
    """Extrai o conjunto de números de linha (1-indexed) adicionados/modificados
    a partir da saída de `git diff -U0`."""
    changed: set[int] = set()
    for line in diff_output.splitlines():
        match = HUNK_HEADER_RE.match(line)
        if not match:
            continue
        start = int(match.group(1))
        count = 1 if match.group(2) is None else int(match.group(2))
        for offset in range(count):
            changed.add(start + offset)
    return changed


def line_col_to_offset(text: str, row: int, col: int) -> int:
    """Converte posição 1-indexed (row, col) em offset de caractere 0-indexed."""
    lines = text.splitlines(keepends=True)
    if row < 1 or col < 1:
        raise ValueError(f"Posição inválida: row={row}, col={col}")
    if row == len(lines) + 1 and col == 1:
        return len(text)
    if row > len(lines):
        raise ValueError(
            f"Linha fora do limite: row={row}, total_lines={len(lines)}"
        )
    line_start = sum(len(line) for line in lines[: row - 1])
    offset = line_start + (col - 1)
    if offset > len(text):
        raise ValueError(
            f"Coluna fora do limite: row={row}, col={col}, len={len(text)}"
        )
    return offset


def edits_conflict(
    a: TextEdit, b: TextEdit, *, allow_adjacent_insert: bool = False
) -> bool:
    """Retorna True se dois edits se sobrepõem.

    Quando `allow_adjacent_insert=True` (usado entre edits gerados juntos pela
    mesma violação, ex.: `LT09` deleta `[6, 7)` e insere `\\n` em `[7, 7)`), uma
    inserção exatamente na borda de uma remoção/substituição é permitida.
    Entre violações distintas (`allow_adjacent_insert=False`), bordas tocando
    são tratadas como conflito para que a segunda regra seja reavaliada no
    próximo passe.
    """
    a_empty = a.start == a.end
    b_empty = b.start == b.end
    if a_empty and b_empty:
        return a.start == b.start
    if a_empty:
        if allow_adjacent_insert:
            return b.start < a.start < b.end
        return b.start <= a.start <= b.end
    if b_empty:
        if allow_adjacent_insert:
            return a.start < b.start < a.end
        return a.start <= b.start <= a.end
    return max(a.start, b.start) < min(a.end, b.end)


def select_non_overlapping_fix_groups(
    groups: list[tuple[str, list[TextEdit]]],
) -> tuple[list[TextEdit], list[str]]:
    """Aceita grupos de edits atomicamente por violação, ignorando grupos que
    conflitam com edits já aceitos no mesmo passe (serão reavaliados no próximo)."""
    accepted_edits: list[TextEdit] = []
    accepted_codes: list[str] = []

    for code, group_edits in groups:
        if not group_edits:
            continue
        # Verifica conflito interno dentro do próprio grupo (permite insert na borda)
        internal_conflict = False
        for idx, edit_a in enumerate(group_edits):
            for edit_b in group_edits[idx + 1 :]:
                if edits_conflict(edit_a, edit_b, allow_adjacent_insert=True):
                    internal_conflict = True
                    break
            if internal_conflict:
                break
        if internal_conflict:
            continue

        # Verifica conflito com edits já aceitos neste passe (conservador nas bordas)
        if any(
            edits_conflict(candidate, existing, allow_adjacent_insert=False)
            for candidate in group_edits
            for existing in accepted_edits
        ):
            continue

        accepted_edits.extend(group_edits)
        accepted_codes.append(code)

    return accepted_edits, accepted_codes


def apply_text_edits(text: str, edits: list[TextEdit]) -> str:
    """Aplica uma lista de edits não sobrepostos à string original."""
    if not edits:
        return text
    ordered = sorted(edits, key=lambda e: (e.start, e.end))
    for idx, edit in enumerate(ordered):
        if not (0 <= edit.start <= edit.end <= len(text)):
            raise ValueError(f"Edit fora dos limites do texto: {edit}")
        if idx > 0 and edits_conflict(
            ordered[idx - 1], edit, allow_adjacent_insert=True
        ):
            raise ValueError(
                f"Edits conflitantes ao aplicar: {ordered[idx - 1]} vs {edit}"
            )

    result = text
    for edit in reversed(ordered):
        result = result[: edit.start] + edit.content + result[edit.end :]
    return result


def effective_line_span(
    start_line: int, end_line: int, end_col: int
) -> range:
    """Retorna o intervalo inclusivo de linhas 1-indexed efetivamente tocadas
    por um edit [start_line..end_line] (quando end_col == 1 em linha seguinte,
    a linha seguinte não é modificada)."""
    eff_end = end_line - 1 if (end_col == 1 and end_line > start_line) else end_line
    return range(start_line, max(start_line, eff_end) + 1)


def _resolve_executable(name: str) -> str:
    resolved = shutil.which(name)
    if not resolved:
        raise RuntimeError(f"Executável não encontrado no PATH: {name}")
    return resolved


def _run_git(args: list[str], repo_root: Path) -> subprocess.CompletedProcess[str]:
    git_bin = _resolve_executable("git")
    proc = subprocess.run(  # noqa: S603 - argumentos fixos/validados sem shell=True
        [git_bin, *args],
        cwd=repo_root,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Comando git falhou ({proc.returncode}): git {' '.join(args)}\n"
            f"{proc.stderr.strip()}"
        )
    return proc


def get_merge_base(base_sha: str, repo_root: Path) -> str:
    """Valida `base_sha` e retorna o merge-base com HEAD."""
    _run_git(["cat-file", "-e", f"{base_sha}^{{commit}}"], repo_root)
    proc = _run_git(["merge-base", base_sha, "HEAD"], repo_root)
    merge_base = proc.stdout.strip()
    if not merge_base:
        raise RuntimeError(f"Não foi possível calcular merge-base para {base_sha}")
    return merge_base


def list_changed_files(
    merge_base: str, repo_root: Path
) -> tuple[list[str], list[str]]:
    """Lista arquivos `.py` e `.sql` alterados entre `merge_base` e o working tree,
    espelhando exatamente os filtros de `.github/workflows/ci-lint.yaml`."""
    py_proc = _run_git(
        [
            "diff",
            "--diff-filter=ACMR",
            "--name-only",
            "-z",
            merge_base,
            "--",
            "pipelines/**",
            "*.py",
        ],
        repo_root,
    )
    py_files = sorted(
        {
            path
            for path in py_proc.stdout.split("\0")
            if path and path.endswith(".py") and (repo_root / path).is_file()
        }
    )

    sql_proc = _run_git(
        [
            "diff",
            "--diff-filter=ACMR",
            "--name-only",
            "-z",
            merge_base,
            "--",
            "queries/",
        ],
        repo_root,
    )
    sql_files = sorted(
        {
            path
            for path in sql_proc.stdout.split("\0")
            if path
            and path.endswith(".sql")
            and not path.startswith(SQL_IGNORED_PREFIXES)
            and (repo_root / path).is_file()
        }
    )

    return py_files, sql_files


def get_changed_lines(merge_base: str, rel_path: str, repo_root: Path) -> set[int]:
    """Retorna as linhas (1-indexed) modificadas no working tree em relação ao
    `merge_base`."""
    proc = _run_git(["diff", "-U0", merge_base, "--", rel_path], repo_root)
    return parse_changed_lines_from_diff(proc.stdout)


def _is_valid_python(source: str, filename: str) -> bool:
    try:
        compile(source, filename, "exec")
        return True
    except SyntaxError:
        return False


def run_ruff_json(
    ruff_cmd: list[str], rel_path: str, repo_root: Path
) -> list[dict]:
    """Executa `ruff check <file> --output-format=json` e valida exit code."""
    proc = subprocess.run(  # noqa: S603 - comando configurado pelo CLI/workflow sem shell=True
        [*ruff_cmd, "check", rel_path, "--output-format=json"],
        cwd=repo_root,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode not in (0, 1):
        raise RuntimeError(
            f"Ruff falhou ao executar em '{rel_path}' (exit {proc.returncode}):\n"
            f"{proc.stderr.strip()}"
        )
    if not proc.stdout.strip():
        raise RuntimeError(
            f"Ruff terminou sem produzir JSON em '{rel_path}' (falha silenciosa)."
        )
    data = json.loads(proc.stdout)
    if not isinstance(data, list):
        raise RuntimeError(f"Saída JSON inesperada do Ruff em '{rel_path}'.")
    return data


def _extract_ruff_diff_violations(
    diagnostics: list[dict], changed_lines: set[int]
) -> list[ViolationInfo]:
    """Filtra violações do Ruff pelas linhas alteradas (mesmo critério do CI)."""
    result: list[ViolationInfo] = []
    for diag in diagnostics:
        loc = diag.get("location") or {}
        row = loc.get("row")
        if isinstance(row, int) and row in changed_lines:
            result.append(
                ViolationInfo(
                    line=row,
                    code=str(diag.get("code") or ""),
                    message=str(diag.get("message") or ""),
                )
            )
    return result


def _collect_ruff_fix_groups(
    text: str, diagnostics: list[dict], changed_lines: set[int]
) -> list[tuple[str, list[TextEdit]]]:
    """Seleciona grupos de edits seguros do Ruff restritos às linhas do diff."""
    groups: list[tuple[str, list[TextEdit]]] = []
    for diag in diagnostics:
        fix = diag.get("fix")
        if not isinstance(fix, dict):
            continue
        if fix.get("applicability") != "safe":
            continue
        raw_edits = fix.get("edits")
        if not isinstance(raw_edits, list) or not raw_edits:
            continue

        code = str(diag.get("code") or "")
        loc = diag.get("location") or {}
        end_loc = diag.get("end_location") or {}
        loc_row = loc.get("row")
        end_row = end_loc.get("row", loc_row)
        if not isinstance(loc_row, int) or not isinstance(end_row, int):
            continue

        # Critério de escopo diff-only:
        # - Para I001 (ordenação de imports), permite se qualquer linha do bloco
        #   de imports foi tocada pelo PR (evita deixar bloco quebrado/incompleto).
        # - Para todas as demais regras, exige que a linha da violação E todas
        #   as linhas editadas pelo fix pertençam às linhas alteradas do PR.
        if code == "I001":
            if not any(r in changed_lines for r in range(loc_row, end_row + 1)):
                continue
        else:
            if loc_row not in changed_lines:
                continue

        parsed_edits: list[TextEdit] = []
        valid_group = True
        for raw_edit in raw_edits:
            e_loc = raw_edit.get("location") or {}
            e_end = raw_edit.get("end_location") or {}
            s_row, s_col = e_loc.get("row"), e_loc.get("column")
            e_row, e_col = e_end.get("row"), e_end.get("column")
            content = raw_edit.get("content")
            if (
                not isinstance(s_row, int)
                or not isinstance(s_col, int)
                or not isinstance(e_row, int)
                or not isinstance(e_col, int)
                or not isinstance(content, str)
            ):
                valid_group = False
                break

            if code != "I001":
                touched = effective_line_span(s_row, e_row, e_col)
                # Permite inserção de nova linha no EOF (W292) quando a última
                # linha do arquivo está em changed_lines.
                total_lines = len(text.splitlines())
                is_eof_insert = (
                    s_row == total_lines + 1
                    and s_col == 1
                    and e_row == s_row
                    and e_col == 1
                    and total_lines in changed_lines
                )
                if not is_eof_insert and not all(
                    ln in changed_lines for ln in touched
                ):
                    valid_group = False
                    break

            try:
                start_off = line_col_to_offset(text, s_row, s_col)
                end_off = line_col_to_offset(text, e_row, e_col)
            except ValueError:
                valid_group = False
                break
            if start_off > end_off:
                valid_group = False
                break
            parsed_edits.append(TextEdit(start=start_off, end=end_off, content=content))

        if valid_group and parsed_edits:
            groups.append((code, parsed_edits))

    return groups


def fix_python_file(
    rel_path: str,
    merge_base: str,
    repo_root: Path,
    ruff_cmd: list[str],
    max_passes: int = 8,
    dry_run: bool = False,
) -> FileResult:
    """Executa auto-fix diff-only com Ruff em um arquivo Python."""
    file_path = repo_root / rel_path
    original_text = file_path.read_text(encoding="utf-8", newline="")
    original_valid_syntax = _is_valid_python(original_text, rel_path)

    changed_lines = get_changed_lines(merge_base, rel_path, repo_root)
    if not changed_lines:
        return FileResult(path=rel_path, linter="ruff")

    diagnostics = run_ruff_json(ruff_cmd, rel_path, repo_root)
    initial_violations = _extract_ruff_diff_violations(diagnostics, changed_lines)

    best_text = original_text
    best_remaining = initial_violations
    best_fixed_codes: list[str] = []

    current_text = original_text
    seen_texts = {original_text}
    applied_codes_so_far: list[str] = []
    passes_done = 0
    warning: str | None = None

    try:
        for _ in range(max_passes):
            if not _extract_ruff_diff_violations(diagnostics, changed_lines):
                break
            groups = _collect_ruff_fix_groups(current_text, diagnostics, changed_lines)
            edits, codes = select_non_overlapping_fix_groups(groups)
            if not edits:
                break

            candidate_text = apply_text_edits(current_text, edits)
            if candidate_text == current_text or candidate_text in seen_texts:
                break

            if original_valid_syntax and not _is_valid_python(candidate_text, rel_path):
                warning = (
                    "Auto-fix do Ruff gerou erro de sintaxe; alteração revertida."
                )
                break

            file_path.write_text(candidate_text, encoding="utf-8", newline="")
            seen_texts.add(candidate_text)
            current_text = candidate_text
            passes_done += 1
            applied_codes_so_far.extend(codes)

            changed_lines = get_changed_lines(merge_base, rel_path, repo_root)
            diagnostics = run_ruff_json(ruff_cmd, rel_path, repo_root)
            current_remaining = _extract_ruff_diff_violations(
                diagnostics, changed_lines
            )
            if len(current_remaining) < len(best_remaining):
                best_text = current_text
                best_remaining = current_remaining
                best_fixed_codes = list(applied_codes_so_far)
    finally:
        final_text = original_text if dry_run else best_text
        if file_path.read_text(encoding="utf-8", newline="") != final_text:
            file_path.write_text(final_text, encoding="utf-8", newline="")

    return FileResult(
        path=rel_path,
        linter="ruff",
        changed=(best_text != original_text),
        initial_violations=initial_violations,
        remaining_violations=best_remaining,
        fixed_codes=sorted(set(best_fixed_codes)),
        passes=passes_done,
        warning=warning,
    )


@contextmanager
def ensure_sqlfluffignore(repo_root: Path) -> Iterator[None]:
    """Garante `.sqlfluffignore` igual ao `ci-lint.yaml` e limpa se foi criado aqui."""
    ignore_path = repo_root / ".sqlfluffignore"
    existed = ignore_path.exists()
    original_content = (
        ignore_path.read_text(encoding="utf-8", newline="") if existed else None
    )
    try:
        if not existed:
            ignore_path.write_text(
                SQLFLUFF_IGNORE_CONTENT, encoding="utf-8", newline=""
            )
        yield
    finally:
        if not existed:
            ignore_path.unlink(missing_ok=True)
        elif original_content is not None:
            ignore_path.write_text(original_content, encoding="utf-8", newline="")


def run_sqlfluff_json(
    sqlfluff_cmd: list[str], rel_path: str, repo_root: Path
) -> list[dict]:
    """Executa `sqlfluff lint <file> --format json` e retorna lista de violações."""
    proc = subprocess.run(  # noqa: S603 - comando configurado pelo CLI/workflow sem shell=True
        [*sqlfluff_cmd, "lint", rel_path, "--format", "json"],
        cwd=repo_root,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode not in (0, 1):
        raise RuntimeError(
            f"SQLFluff falhou ao executar em '{rel_path}' (exit {proc.returncode}):\n"
            f"{proc.stderr.strip()}"
        )
    if not proc.stdout.strip():
        raise RuntimeError(
            f"SQLFluff terminou sem produzir JSON em '{rel_path}' (falha silenciosa)."
        )
    data = json.loads(proc.stdout)
    if not isinstance(data, list):
        raise RuntimeError(f"Saída JSON inesperada do SQLFluff em '{rel_path}'.")
    violations: list[dict] = []
    for entry in data:
        if isinstance(entry, dict):
            violations.extend(entry.get("violations") or [])
    return violations


def _extract_sqlfluff_diff_violations(
    violations: list[dict], changed_lines: set[int]
) -> list[ViolationInfo]:
    """Filtra violações do SQLFluff pelas linhas alteradas (mesmo critério do CI)."""
    result: list[ViolationInfo] = []
    for viol in violations:
        line_no = viol.get("start_line_no")
        if isinstance(line_no, int) and line_no in changed_lines:
            result.append(
                ViolationInfo(
                    line=line_no,
                    code=str(viol.get("code") or ""),
                    message=str(viol.get("description") or ""),
                )
            )
    return result


def _has_sqlfluff_fatal_error(violations: list[dict]) -> bool:
    return any(v.get("code") in ("PRS", "TMP") for v in violations)


def sqlfluff_fix_touched_lines(
    text: str,
    s_pos: int,
    e_pos: int,
    s_line: int,
    e_line: int,
    e_col: int,
    edit_str: str,
) -> range:
    """Calcula as linhas efetivamente modificadas por um fix do SQLFluff.

    Trata o padrão de indentação (`LT02`) em que o SQLFluff substitui apenas o
    `\\n` final da linha `L-1` por `\\n    `, preservando `L-1` intacta e
    modificando exclusivamente a linha `L`.
    """
    replaced = text[s_pos:e_pos]
    if (
        replaced in ("\n", "\r\n")
        and edit_str.startswith(replaced)
        and e_line == s_line + 1
        and e_col == 1
    ):
        return range(e_line, e_line + 1)
    return effective_line_span(s_line, e_line, e_col)


def _collect_sqlfluff_fix_groups(
    text: str, violations: list[dict], changed_lines: set[int]
) -> list[tuple[str, list[TextEdit]]]:
    """Seleciona grupos de edits do SQLFluff estritamente dentro das linhas
    alteradas pelo PR, protegendo tags Jinja."""
    groups: list[tuple[str, list[TextEdit]]] = []
    for viol in violations:
        code = str(viol.get("code") or "")
        if code in ("PRS", "TMP"):
            continue
        start_line_no = viol.get("start_line_no")
        if not isinstance(start_line_no, int) or start_line_no not in changed_lines:
            continue
        raw_fixes = viol.get("fixes")
        if not isinstance(raw_fixes, list) or not raw_fixes:
            continue

        parsed_edits: list[TextEdit] = []
        valid_group = True
        for raw_fix in raw_fixes:
            if not isinstance(raw_fix, dict):
                valid_group = False
                break
            s_pos = raw_fix.get("start_file_pos")
            e_pos = raw_fix.get("end_file_pos")
            s_line = raw_fix.get("start_line_no")
            e_line = raw_fix.get("end_line_no")
            e_col = raw_fix.get("end_line_pos")
            edit_str = raw_fix.get("edit", "")
            if (
                not isinstance(s_pos, int)
                or not isinstance(e_pos, int)
                or not isinstance(s_line, int)
                or not isinstance(e_line, int)
                or not isinstance(e_col, int)
                or not isinstance(edit_str, str)
            ):
                valid_group = False
                break
            if not (0 <= s_pos <= e_pos <= len(text)):
                valid_group = False
                break

            touched = sqlfluff_fix_touched_lines(
                text, s_pos, e_pos, s_line, e_line, e_col, edit_str
            )
            if not all(ln in changed_lines for ln in touched):
                valid_group = False
                break

            # Proteção contra alteração acidental de tags Jinja fora da regra JJ01
            if code != "JJ01":
                replaced_slice = text[s_pos:e_pos]
                if any(marker in replaced_slice for marker in JINJA_MARKERS):
                    valid_group = False
                    break

            parsed_edits.append(TextEdit(start=s_pos, end=e_pos, content=edit_str))

        if valid_group and parsed_edits:
            groups.append((code, parsed_edits))

    return groups


def fix_sql_file(
    rel_path: str,
    merge_base: str,
    repo_root: Path,
    sqlfluff_cmd: list[str],
    max_passes: int = 8,
    dry_run: bool = False,
) -> FileResult:
    """Executa auto-fix diff-only com SQLFluff em um arquivo SQL."""
    file_path = repo_root / rel_path
    original_text = file_path.read_text(encoding="utf-8", newline="")

    changed_lines = get_changed_lines(merge_base, rel_path, repo_root)
    if not changed_lines:
        return FileResult(path=rel_path, linter="sqlfluff")

    violations = run_sqlfluff_json(sqlfluff_cmd, rel_path, repo_root)
    initial_has_fatal = _has_sqlfluff_fatal_error(violations)
    initial_violations = _extract_sqlfluff_diff_violations(
        violations, changed_lines
    )

    best_text = original_text
    best_remaining = initial_violations
    best_fixed_codes: list[str] = []

    current_text = original_text
    seen_texts = {original_text}
    applied_codes_so_far: list[str] = []
    passes_done = 0
    warning: str | None = None

    try:
        for _ in range(max_passes):
            if not _extract_sqlfluff_diff_violations(violations, changed_lines):
                break
            groups = _collect_sqlfluff_fix_groups(
                current_text, violations, changed_lines
            )
            edits, codes = select_non_overlapping_fix_groups(groups)
            if not edits:
                break

            candidate_text = apply_text_edits(current_text, edits)
            if candidate_text == current_text or candidate_text in seen_texts:
                break

            file_path.write_text(candidate_text, encoding="utf-8", newline="")
            seen_texts.add(candidate_text)
            current_text = candidate_text
            passes_done += 1
            applied_codes_so_far.extend(codes)

            changed_lines = get_changed_lines(merge_base, rel_path, repo_root)
            violations = run_sqlfluff_json(sqlfluff_cmd, rel_path, repo_root)
            if not initial_has_fatal and _has_sqlfluff_fatal_error(violations):
                warning = (
                    "Auto-fix do SQLFluff introduziu erro de parse/template "
                    "(PRS/TMP); alteração revertida."
                )
                break

            current_remaining = _extract_sqlfluff_diff_violations(
                violations, changed_lines
            )
            if len(current_remaining) < len(best_remaining):
                best_text = current_text
                best_remaining = current_remaining
                best_fixed_codes = list(applied_codes_so_far)
    finally:
        final_text = original_text if dry_run else best_text
        if file_path.read_text(encoding="utf-8", newline="") != final_text:
            file_path.write_text(final_text, encoding="utf-8", newline="")

    return FileResult(
        path=rel_path,
        linter="sqlfluff",
        changed=(best_text != original_text),
        initial_violations=initial_violations,
        remaining_violations=best_remaining,
        fixed_codes=sorted(set(best_fixed_codes)),
        passes=passes_done,
        warning=warning,
    )


def build_report(results: list[FileResult], dry_run: bool) -> dict:
    fixed_files = [r.path for r in results if r.changed]
    remaining_files = [r for r in results if r.remaining_violations]
    warnings = [
        {"path": r.path, "linter": r.linter, "warning": r.warning}
        for r in results
        if r.warning
    ]
    return {
        "dry_run": dry_run,
        "checked_files_count": len(results),
        "fixed_files": fixed_files,
        "remaining_violations_count": sum(
            len(r.remaining_violations) for r in remaining_files
        ),
        "warnings": warnings,
        "results": [asdict(r) for r in results],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Auto-fix diff-only de lint (Ruff + SQLFluff)."
    )
    parser.add_argument(
        "--base-sha",
        required=True,
        help="SHA base do PR (github.event.pull_request.base.sha).",
    )
    parser.add_argument(
        "--repo-root",
        default=".",
        help="Diretório raiz do repositório git (padrão: diretório atual).",
    )
    parser.add_argument(
        "--ruff-cmd",
        default="uv run python -m ruff",
        help="Comando base para executar o Ruff.",
    )
    parser.add_argument(
        "--sqlfluff-cmd",
        default="sqlfluff",
        help="Comando base para executar o SQLFluff.",
    )
    parser.add_argument(
        "--max-passes",
        type=int,
        default=8,
        help="Número máximo de passes de auto-fix por arquivo.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simula os fixes sem manter alterações gravadas em disco.",
    )
    parser.add_argument(
        "--report-json",
        default=None,
        help="Caminho opcional para salvar relatório estruturado em JSON.",
    )
    args = parser.parse_args(argv)

    repo_root = Path(args.repo_root).resolve()
    ruff_cmd = shlex.split(args.ruff_cmd)
    sqlfluff_cmd = shlex.split(args.sqlfluff_cmd)

    merge_base = get_merge_base(args.base_sha, repo_root)
    py_files, sql_files = list_changed_files(merge_base, repo_root)

    results: list[FileResult] = []
    for rel_path in py_files:
        print(f"== Auto-fix Ruff (diff-only): {rel_path} ==")
        res = fix_python_file(
            rel_path=rel_path,
            merge_base=merge_base,
            repo_root=repo_root,
            ruff_cmd=ruff_cmd,
            max_passes=args.max_passes,
            dry_run=args.dry_run,
        )
        results.append(res)
        print(
            f"   inicial={len(res.initial_violations)} "
            f"restantes={len(res.remaining_violations)} "
            f"alterado={res.changed} "
            f"regras={','.join(res.fixed_codes) or '-'}"
        )

    if sql_files:
        with ensure_sqlfluffignore(repo_root):
            for rel_path in sql_files:
                print(f"== Auto-fix SQLFluff (diff-only): {rel_path} ==")
                res = fix_sql_file(
                    rel_path=rel_path,
                    merge_base=merge_base,
                    repo_root=repo_root,
                    sqlfluff_cmd=sqlfluff_cmd,
                    max_passes=args.max_passes,
                    dry_run=args.dry_run,
                )
                results.append(res)
                print(
                    f"   inicial={len(res.initial_violations)} "
                    f"restantes={len(res.remaining_violations)} "
                    f"alterado={res.changed} "
                    f"regras={','.join(res.fixed_codes) or '-'}"
                )

    report = build_report(results, dry_run=args.dry_run)
    if args.report_json:
        report_path = Path(args.report_json)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

    print(
        f"Resumo: {report['checked_files_count']} arquivo(s) verificado(s), "
        f"{len(report['fixed_files'])} corrigido(s), "
        f"{report['remaining_violations_count']} violação(ões) restante(s)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
