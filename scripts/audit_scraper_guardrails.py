#!/usr/bin/env python3
"""Static AST guardrails for scrapers/, dags/, deploy/, and scripts/ (Wave 2A/4).

Supports fast whole-file scanning (``--files``) and CI diff-ratchet mode
(``--base REF --head REF``) so existing untouched legacy code does not fail CI
while any newly added or modified code is checked in <2s.

Exit codes:
    0: clean (or run without --check)
    1: findings detected with --check
    2: CLI usage error
    3: git / repository error
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_AUDIT_ROOTS = ("scrapers", "dags", "deploy", "scripts")

RULE_UNBOUNDED_GZIP = "UNBOUNDED_GZIP"
RULE_UNCLOSED_RESOURCE = "UNCLOSED_RESOURCE"
RULE_NON_ATOMIC_STATE_WRITE = "NON_ATOMIC_STATE_WRITE"
RULE_UNSAFE_BASH_TEMPLATE = "UNSAFE_BASH_TEMPLATE"
RULE_RAW_PATH_TRAVERSAL = "RAW_PATH_TRAVERSAL"

ALL_RULES = frozenset(
    {
        RULE_UNBOUNDED_GZIP,
        RULE_UNCLOSED_RESOURCE,
        RULE_NON_ATOMIC_STATE_WRITE,
        RULE_UNSAFE_BASH_TEMPLATE,
        RULE_RAW_PATH_TRAVERSAL,
    }
)

_DISABLE_RE = re.compile(r"#\s*guardrail:\s*disable=([A-Za-z0-9_,\s-]+)", re.IGNORECASE)
_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
_ZERO_SHA_RE = re.compile(r"^0+$")

_STATE_FILE_TOKENS = ("state", "checkpoint", "manifest", "registry")
_STATE_TARGET_TOKENS = ("state", "checkpoint")
_SAFE_RESOURCE_WRAPPERS = frozenset(
    {"managed_resource", "managed_connection", "closing", "enter_context"}
)
_SAFE_STATE_HELPERS = frozenset(
    {
        "atomic_write_bytes",
        "atomic_write_text",
        "atomic_write_json",
        "mkstemp",
        "NamedTemporaryFile",
    }
)
_SAFE_RAW_HELPERS = frozenset(
    {"safe_join_under", "validate_path_segment", "is_relative_to"}
)
_PATH_HINT_RE = re.compile(r"(?:^|_)(?:path|dir|root|base|folder|store|dest|file)(?:s)?$")


@dataclass(frozen=True)
class Finding:
    rule: str
    path: str
    line: int
    end_line: int
    message: str


@dataclass(frozen=True)
class _ImportState:
    gzip_aliases: frozenset[str]
    gzip_decompress_aliases: frozenset[str]
    requests_aliases: frozenset[str]
    session_aliases: frozenset[str]
    trino_dbapi_aliases: frozenset[str]
    trino_aliases: frozenset[str]
    trino_connect_aliases: frozenset[str]
    os_path_aliases: frozenset[str]
    os_aliases: frozenset[str]
    os_path_join_aliases: frozenset[str]
    os_replace_aliases: frozenset[str]
    path_cls_aliases: frozenset[str]
    bash_operator_aliases: frozenset[str]


def _collect_imports(tree: ast.Module) -> _ImportState:
    gzip_aliases: set[str] = set()
    gzip_decompress_aliases: set[str] = set()
    requests_aliases: set[str] = set()
    session_aliases: set[str] = set()
    trino_dbapi_aliases: set[str] = set()
    trino_aliases: set[str] = set()
    trino_connect_aliases: set[str] = set()
    os_path_aliases: set[str] = set()
    os_aliases: set[str] = set()
    os_path_join_aliases: set[str] = set()
    os_replace_aliases: set[str] = set()
    path_cls_aliases: set[str] = {"Path", "PurePath", "PurePosixPath", "PosixPath"}
    bash_operator_aliases: set[str] = {"BashOperator"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                asname = alias.asname or alias.name.split(".")[0]
                if alias.name == "gzip":
                    gzip_aliases.add(asname)
                elif alias.name == "requests":
                    requests_aliases.add(asname)
                elif alias.name == "curl_cffi.requests":
                    if alias.asname:
                        requests_aliases.add(alias.asname)
                elif alias.name == "trino.dbapi":
                    if alias.asname:
                        trino_dbapi_aliases.add(alias.asname)
                    else:
                        trino_aliases.add("trino")
                elif alias.name == "trino":
                    trino_aliases.add(asname)
                elif alias.name == "os":
                    os_aliases.add(asname)
                elif alias.name == "os.path" and alias.asname:
                    os_path_aliases.add(alias.asname)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            for alias in node.names:
                name = alias.name
                asname = alias.asname or name
                if mod == "gzip" and name == "decompress":
                    gzip_decompress_aliases.add(asname)
                elif mod in {"requests", "curl_cffi.requests"} and name == "Session":
                    session_aliases.add(asname)
                elif mod == "curl_cffi" and name == "requests":
                    requests_aliases.add(asname)
                elif mod == "trino" and name == "dbapi":
                    trino_dbapi_aliases.add(asname)
                elif mod == "trino.dbapi" and name == "connect":
                    trino_connect_aliases.add(asname)
                elif mod == "os" and name == "path":
                    os_path_aliases.add(asname)
                elif mod == "os" and name == "replace":
                    os_replace_aliases.add(asname)
                elif mod in {"os.path", "posixpath"} and name == "join":
                    os_path_join_aliases.add(asname)
                elif mod == "pathlib" and name in {"Path", "PurePath", "PurePosixPath", "PosixPath"}:
                    path_cls_aliases.add(asname)
                elif "bash" in mod and name.endswith("BashOperator"):
                    bash_operator_aliases.add(asname)

    return _ImportState(
        gzip_aliases=frozenset(gzip_aliases),
        gzip_decompress_aliases=frozenset(gzip_decompress_aliases),
        requests_aliases=frozenset(requests_aliases),
        session_aliases=frozenset(session_aliases),
        trino_dbapi_aliases=frozenset(trino_dbapi_aliases),
        trino_aliases=frozenset(trino_aliases),
        trino_connect_aliases=frozenset(trino_connect_aliases),
        os_path_aliases=frozenset(os_path_aliases),
        os_aliases=frozenset(os_aliases),
        os_path_join_aliases=frozenset(os_path_join_aliases),
        os_replace_aliases=frozenset(os_replace_aliases),
        path_cls_aliases=frozenset(path_cls_aliases),
        bash_operator_aliases=frozenset(bash_operator_aliases),
    )


def _attr_chain(node: ast.AST) -> list[str] | None:
    parts: list[str] = []
    cur = node
    while isinstance(cur, ast.Attribute):
        parts.append(cur.attr)
        cur = cur.value
    if isinstance(cur, ast.Name):
        parts.append(cur.id)
        parts.reverse()
        return parts
    return None


def _call_name(node: ast.Call) -> str | None:
    if isinstance(node.func, ast.Name):
        return node.func.id
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    return None


def _is_gzip_decompress(call: ast.Call, imp: _ImportState) -> bool:
    if isinstance(call.func, ast.Name):
        return call.func.id in imp.gzip_decompress_aliases
    chain = _attr_chain(call.func)
    return bool(chain and len(chain) == 2 and chain[0] in imp.gzip_aliases and chain[1] == "decompress")


def _is_bash_operator_call(call: ast.Call, imp: _ImportState) -> bool:
    if _call_name(call) in imp.bash_operator_aliases:
        return True
    if (
        isinstance(call.func, ast.Attribute)
        and call.func.attr == "partial"
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id in imp.bash_operator_aliases
    ):
        return True
    return False


def _is_resource_call(call: ast.Call, imp: _ImportState) -> str | None:
    if isinstance(call.func, ast.Name):
        if call.func.id in imp.session_aliases:
            return "requests.Session()"
        if call.func.id in imp.trino_connect_aliases:
            return "trino.dbapi.connect()"
        return None
    chain = _attr_chain(call.func)
    if not chain:
        return None
    if len(chain) == 2 and chain[0] in imp.requests_aliases and chain[1] == "Session":
        return f"{chain[0]}.Session()"
    if len(chain) == 3 and chain[0] == "curl_cffi" and chain[1] == "requests" and chain[2] == "Session":
        return "curl_cffi.requests.Session()"
    if len(chain) == 2 and chain[0] in imp.trino_dbapi_aliases and chain[1] == "connect":
        return f"{chain[0]}.connect()"
    if len(chain) == 3 and chain[0] in imp.trino_aliases and chain[1] == "dbapi" and chain[2] == "connect":
        return "trino.dbapi.connect()"
    return None


def _is_os_path_join(call: ast.Call, imp: _ImportState) -> bool:
    if isinstance(call.func, ast.Name):
        return call.func.id in imp.os_path_join_aliases
    chain = _attr_chain(call.func)
    if not chain:
        return False
    if len(chain) == 2 and chain[0] in imp.os_path_aliases and chain[1] == "join":
        return True
    if len(chain) == 3 and chain[0] in imp.os_aliases and chain[1] == "path" and chain[2] == "join":
        return True
    return False


def _disabled_rules_for_line(lines: list[str], lineno: int) -> set[str]:
    if not (1 <= lineno <= len(lines)):
        return set()
    match = _DISABLE_RE.search(lines[lineno - 1])
    if not match:
        return set()
    tokens = {tok.strip().upper() for tok in match.group(1).split(",") if tok.strip()}
    if "ALL" in tokens:
        return set(ALL_RULES)
    return tokens


def _collect_var_map(scope_nodes: Sequence[ast.AST]) -> dict[str, list[ast.AST]]:
    mapping: dict[str, list[ast.AST]] = {}
    for node in scope_nodes:
        if isinstance(node, ast.Assign):
            for tgt in node.targets:
                if isinstance(tgt, ast.Name):
                    mapping.setdefault(tgt.id, []).append(node.value)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            mapping.setdefault(node.target.id, []).append(node.value)
        elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name):
            mapping.setdefault(node.target.id, []).append(node.value)
    return mapping


def _extract_string_literals(
    expr: ast.AST,
    var_map: dict[str, list[ast.AST]] | None = None,
) -> list[str]:
    literals: list[str] = []
    visited_nodes: set[int] = set()
    visited_vars: set[str] = set()
    stack: list[ast.AST] = [expr]
    while stack:
        cur = stack.pop()
        nid = id(cur)
        if nid in visited_nodes:
            continue
        visited_nodes.add(nid)

        if isinstance(cur, ast.Constant) and isinstance(cur.value, str):
            literals.append(cur.value)
        elif isinstance(cur, ast.JoinedStr):
            stack.extend(reversed(cur.values))
        elif isinstance(cur, ast.FormattedValue):
            stack.append(cur.value)
        elif isinstance(cur, ast.BinOp) and isinstance(cur.op, (ast.Add, ast.Mod)):
            stack.append(cur.right)
            stack.append(cur.left)
        elif isinstance(cur, (ast.Tuple, ast.List, ast.Set)):
            stack.extend(reversed(cur.elts))
        elif isinstance(cur, ast.Dict):
            for val in reversed(cur.values):
                if val is not None:
                    stack.append(val)
        elif isinstance(cur, ast.Call):
            if isinstance(cur.func, ast.Attribute) and cur.func.attr in {"format", "join"}:
                for kw in reversed(cur.keywords):
                    stack.append(kw.value)
                stack.extend(reversed(cur.args))
                stack.append(cur.func.value)
        elif isinstance(cur, ast.Name) and var_map is not None and cur.id in var_map:
            if cur.id not in visited_vars:
                visited_vars.add(cur.id)
                stack.extend(reversed(var_map[cur.id]))

    return literals


def _contains_jinja(expr: ast.AST, var_map: dict[str, list[ast.AST]] | None = None) -> bool:
    return any("{{" in s for s in _extract_string_literals(expr, var_map))


def _scope_blocks(tree: ast.Module) -> list[tuple[ast.AST, list[ast.stmt]]]:
    """Return function/class nodes plus top-level module statements as separate scopes."""
    scopes: list[tuple[ast.AST, list[ast.stmt]]] = []
    top_stmts = [
        s for s in tree.body if not isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
    ]
    if top_stmts:
        scopes.append((tree, top_stmts))
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            scopes.append((node, node.body))
    return scopes


def _iter_scope_nodes(stmts: Sequence[ast.AST]) -> Iterable[ast.AST]:
    """Walk statements without descending into nested function or class definitions."""
    stack = [
        stmt
        for stmt in stmts
        if not isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
    ]
    while stack:
        cur = stack.pop()
        yield cur
        for child in ast.iter_child_nodes(cur):
            if not isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                stack.append(child)


def _getattr_close_target(expr: ast.AST) -> str | None:
    if (
        isinstance(expr, ast.Call)
        and isinstance(expr.func, ast.Name)
        and expr.func.id == "getattr"
        and len(expr.args) >= 2
        and isinstance(expr.args[0], ast.Name)
        and isinstance(expr.args[1], ast.Constant)
        and expr.args[1].value == "close"
    ):
        return expr.args[0].id
    return None


def _returned_or_closed_vars(scope_nodes: Sequence[ast.AST]) -> set[str]:
    handled: set[str] = set()
    for node in scope_nodes:
        if isinstance(node, ast.Try):
            close_fn_aliases: dict[str, str] = {}
            for fnode in node.finalbody:
                for sub in ast.walk(fnode):
                    if isinstance(sub, ast.Assign) and len(sub.targets) == 1 and isinstance(sub.targets[0], ast.Name):
                        target_var = _getattr_close_target(sub.value)
                        if target_var is not None:
                            close_fn_aliases[sub.targets[0].id] = target_var
                    elif (
                        isinstance(sub, ast.AnnAssign)
                        and isinstance(sub.target, ast.Name)
                        and sub.value is not None
                    ):
                        target_var = _getattr_close_target(sub.value)
                        if target_var is not None:
                            close_fn_aliases[sub.target.id] = target_var
            for fnode in node.finalbody:
                for sub in ast.walk(fnode):
                    if isinstance(sub, ast.Call):
                        if (
                            isinstance(sub.func, ast.Attribute)
                            and sub.func.attr == "close"
                            and isinstance(sub.func.value, ast.Name)
                        ):
                            handled.add(sub.func.value.id)
                        elif isinstance(sub.func, ast.Name) and sub.func.id in close_fn_aliases:
                            handled.add(close_fn_aliases[sub.func.id])
                        else:
                            direct_target = _getattr_close_target(sub.func)
                            if direct_target is not None:
                                handled.add(direct_target)
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                ctx = item.context_expr
                if (
                    isinstance(ctx, ast.Call)
                    and _call_name(ctx) in _SAFE_RESOURCE_WRAPPERS
                    and ctx.args
                    and isinstance(ctx.args[0], ast.Name)
                ):
                    handled.add(ctx.args[0].id)
        elif isinstance(node, (ast.Return, ast.Yield)) and node.value is not None:
            for sub in ast.walk(node.value):
                if isinstance(sub, ast.Name):
                    handled.add(sub.id)
        elif isinstance(node, ast.Assign) and isinstance(node.value, ast.Name):
            if all(isinstance(t, ast.Attribute) for t in node.targets):
                handled.add(node.value.id)
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Attribute)
            and isinstance(node.value, ast.Name)
        ):
            handled.add(node.value.id)
    return handled


def _mark_call_and_direct_args_safe(expr: ast.AST, safe_ids: set[int]) -> None:
    safe_ids.add(id(expr))
    if isinstance(expr, ast.Call):
        for arg in expr.args:
            safe_ids.add(id(arg))
        for kw in expr.keywords:
            safe_ids.add(id(kw.value))


def _collect_safe_wrapped_calls(scope_nodes: Sequence[ast.AST]) -> set[int]:
    """Return AST node ids of resource calls managed via with/return/yield/self-attr."""
    safe_ids: set[int] = set()
    handled_vars = _returned_or_closed_vars(scope_nodes)

    for node in scope_nodes:
        if isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                ctx = item.context_expr
                safe_ids.add(id(ctx))
                if isinstance(ctx, ast.Call) and _call_name(ctx) in _SAFE_RESOURCE_WRAPPERS:
                    for arg in ctx.args:
                        safe_ids.add(id(arg))
        elif isinstance(node, (ast.Return, ast.Yield)) and node.value is not None:
            for sub in ast.walk(node.value):
                safe_ids.add(id(sub))
        elif isinstance(node, ast.Assign):
            if all(isinstance(t, ast.Attribute) for t in node.targets):
                _mark_call_and_direct_args_safe(node.value, safe_ids)
            elif (
                len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id in handled_vars
            ):
                _mark_call_and_direct_args_safe(node.value, safe_ids)
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            if isinstance(node.target, ast.Attribute):
                _mark_call_and_direct_args_safe(node.value, safe_ids)
            elif isinstance(node.target, ast.Name) and node.target.id in handled_vars:
                _mark_call_and_direct_args_safe(node.value, safe_ids)
        elif isinstance(node, ast.Call) and _call_name(node) in _SAFE_RESOURCE_WRAPPERS:
            for arg in node.args:
                if isinstance(arg, ast.Call):
                    safe_ids.add(id(arg))
    return safe_ids


def _scope_has_any_call(scope_nodes: Sequence[ast.AST], names: frozenset[str]) -> bool:
    for node in scope_nodes:
        if isinstance(node, ast.Call) and _call_name(node) in names:
            return True
    return False


def _is_atomic_fs_replace_call(
    call: ast.Call,
    path_vars: set[str],
    temp_vars: set[str],
    imp: _ImportState,
) -> bool:
    if isinstance(call.func, ast.Name):
        return call.func.id in imp.os_replace_aliases
    chain = _attr_chain(call.func)
    if chain and len(chain) == 2 and chain[0] in imp.os_aliases and chain[1] == "replace":
        return True
    if isinstance(call.func, ast.Attribute) and call.func.attr == "replace" and len(call.args) == 1:
        receiver = call.func.value
        if isinstance(receiver, ast.Name) and receiver.id in temp_vars:
            return True
        if _is_path_expr(receiver, path_vars, imp):
            return True
    return False


def _scope_has_atomic_state_helper(
    scope_nodes: Sequence[ast.AST],
    path_vars: set[str],
    temp_vars: set[str],
    imp: _ImportState,
) -> bool:
    for node in scope_nodes:
        if isinstance(node, ast.Call):
            if _call_name(node) in _SAFE_STATE_HELPERS:
                return True
            if _is_atomic_fs_replace_call(node, path_vars, temp_vars, imp):
                return True
    return False


def _temp_path_vars(scope_nodes: Sequence[ast.AST]) -> set[str]:
    vars_set: set[str] = set()
    for node in scope_nodes:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            if _call_name(node.value) in {"mkstemp", "NamedTemporaryFile", "TemporaryFile"}:
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        vars_set.add(tgt.id)
                    elif isinstance(tgt, ast.Tuple) and len(tgt.elts) == 2 and isinstance(tgt.elts[1], ast.Name):
                        vars_set.add(tgt.elts[1].id)
    return vars_set


def _is_hexdigest_call(expr: ast.AST) -> bool:
    return (
        isinstance(expr, ast.Call)
        and isinstance(expr.func, ast.Attribute)
        and expr.func.attr == "hexdigest"
        and not expr.args
    )


def _if_guards_traversal_on_vars(node: ast.If) -> set[str]:
    """Detect ``if ... '..' ... startswith('/') ...: raise ...`` path validation guards."""
    if not any(isinstance(sub, ast.Raise) for stmt in node.body for sub in ast.walk(stmt)):
        return set()
    constants = {
        sub.value
        for sub in ast.walk(node.test)
        if isinstance(sub, ast.Constant) and isinstance(sub.value, str)
    }
    if ".." not in constants or "/" not in constants:
        return set()
    checked_names: set[str] = set()
    for sub in ast.walk(node.test):
        if (
            isinstance(sub, ast.Call)
            and isinstance(sub.func, ast.Attribute)
            and sub.func.attr in {"startswith", "split"}
            and isinstance(sub.func.value, ast.Name)
        ):
            checked_names.add(sub.func.value.id)
    return checked_names


def _sanitized_path_vars(scope_nodes: Sequence[ast.AST], imp: _ImportState) -> set[str]:
    safe_vars: set[str] = set()
    for node in scope_nodes:
        if isinstance(node, ast.If):
            safe_vars.update(_if_guards_traversal_on_vars(node))

    # Propagate direct assignments (validate_path_segment, safe_join_under, hexdigest, PurePosixPath(safe_var))
    changed = True
    while changed:
        changed = False
        for node in scope_nodes:
            val: ast.AST | None = None
            targets: list[ast.AST] = []
            if isinstance(node, ast.Assign):
                val = node.value
                targets = list(node.targets)
            elif isinstance(node, ast.AnnAssign) and node.value is not None:
                val = node.value
                targets = [node.target]
            if not isinstance(val, ast.Call):
                continue
            is_safe_source = (
                _call_name(val) in {"validate_path_segment", "safe_join_under"}
                or _is_hexdigest_call(val)
                or (
                    _call_name(val) in imp.path_cls_aliases
                    and len(val.args) == 1
                    and isinstance(val.args[0], ast.Name)
                    and val.args[0].id in safe_vars
                )
            )
            if is_safe_source:
                for tgt in targets:
                    if isinstance(tgt, ast.Name) and tgt.id not in safe_vars:
                        safe_vars.add(tgt.id)
                        changed = True
    return safe_vars


def _is_safe_path_segment_expr(expr: ast.AST, sanitized_vars: set[str]) -> bool:
    if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
        val = expr.value
        return bool(val) and val not in {".", ".."} and ".." not in val.split("/") and "\\" not in val and "\x00" not in val
    if isinstance(expr, ast.Name):
        return expr.id in sanitized_vars
    if _is_hexdigest_call(expr):
        return True
    if isinstance(expr, ast.JoinedStr) and expr.values:
        const_concat = []
        for part in expr.values:
            if isinstance(part, ast.Constant) and isinstance(part.value, str):
                if "/" in part.value or "\\" in part.value or "\x00" in part.value or ".." in part.value:
                    return False
                const_concat.append(part.value)
            elif isinstance(part, ast.FormattedValue):
                if not _is_safe_path_segment_expr(part.value, sanitized_vars):
                    return False
            else:
                return False
        joined = "".join(const_concat)
        return joined not in {".", ".."}
    return False


def _path_vars_in_scope(scope_node: ast.AST, scope_nodes: Sequence[ast.AST], imp: _ImportState) -> set[str]:
    path_vars: set[str] = set()
    if isinstance(scope_node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        for arg in [*scope_node.args.posonlyargs, *scope_node.args.args, *scope_node.args.kwonlyargs]:
            if _PATH_HINT_RE.search(arg.arg):
                path_vars.add(arg.arg)
            elif arg.annotation and any(
                isinstance(sub, ast.Name) and sub.id in imp.path_cls_aliases
                for sub in ast.walk(arg.annotation)
            ):
                path_vars.add(arg.arg)
    for node in scope_nodes:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if _is_path_expr(node.value, path_vars, imp) or _PATH_HINT_RE.search(name):
                path_vars.add(name)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            name = node.target.id
            if (node.value and _is_path_expr(node.value, path_vars, imp)) or _PATH_HINT_RE.search(name):
                path_vars.add(name)
    return path_vars


def _is_path_expr(expr: ast.AST, path_vars: set[str], imp: _ImportState) -> bool:
    if isinstance(expr, ast.Call):
        if _call_name(expr) in imp.path_cls_aliases:
            return True
        if (
            isinstance(expr.func, ast.Attribute)
            and expr.func.attr in {"resolve", "expanduser", "absolute", "with_name", "with_suffix"}
            and _is_path_expr(expr.func.value, path_vars, imp)
        ):
            return True
    if isinstance(expr, ast.Name) and expr.id in path_vars:
        return True
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Div):
        return _is_path_expr(expr.left, path_vars, imp)
    return False


def _expr_hints_state(expr: ast.AST) -> bool:
    for lit in _extract_string_literals(expr):
        low = lit.lower()
        if any(tok in low for tok in _STATE_TARGET_TOKENS):
            return True
    for sub in ast.walk(expr):
        if isinstance(sub, ast.Name):
            low = sub.id.lower()
            if any(tok in low for tok in _STATE_TARGET_TOKENS):
                return True
        elif isinstance(sub, ast.Attribute):
            low = sub.attr.lower()
            if any(tok in low for tok in _STATE_TARGET_TOKENS):
                return True
    return False


def _is_flock_lock_target(
    expr: ast.AST,
    scope_uses_flock: bool,
    var_map: dict[str, list[ast.AST]] | None = None,
) -> bool:
    if not scope_uses_flock:
        return False
    leaf_name: str | None = None
    if isinstance(expr, ast.Name):
        leaf_name = expr.id.lower()
    elif isinstance(expr, ast.Attribute):
        leaf_name = expr.attr.lower()
    if leaf_name is not None and (
        leaf_name == "lock" or leaf_name.endswith(("_lock", "lock_path", "lock_file"))
    ):
        return True

    roots: list[ast.AST] = [expr]
    if isinstance(expr, ast.Name) and var_map is not None and expr.id in var_map:
        roots.extend(var_map[expr.id])
    for root in roots:
        for sub in ast.walk(root):
            if isinstance(sub, ast.Constant) and isinstance(sub.value, str):
                low = sub.value.lower()
                if low == "lock" or low.endswith((".lock", "/lock")):
                    return True
    return False


def _extract_write_open_target(call: ast.Call) -> ast.AST | None:
    target_expr: ast.AST | None = None
    mode_expr: ast.AST | None = None

    if isinstance(call.func, ast.Name) and call.func.id == "open":
        if not call.args:
            return None
        target_expr = call.args[0]
        if len(call.args) >= 2:
            mode_expr = call.args[1]
    elif isinstance(call.func, ast.Attribute) and call.func.attr == "open":
        target_expr = call.func.value
        if len(call.args) >= 1:
            mode_expr = call.args[0]
    else:
        return None

    if mode_expr is None:
        for kw in call.keywords:
            if kw.arg == "mode":
                mode_expr = kw.value
                break

    if isinstance(mode_expr, ast.Constant) and isinstance(mode_expr.value, str):
        if "w" in mode_expr.value or "x" in mode_expr.value:
            return target_expr
    return None


def _node_span(node: ast.AST) -> tuple[int, int]:
    start = getattr(node, "lineno", 1)
    end = getattr(node, "end_lineno", start) or start
    return start, max(start, end)


def analyze_source(path: Path, source: str, *, display_path: str | None = None) -> list[Finding]:
    """Inspect a single Python source file and return sorted guardrail findings."""
    shown = display_path or path.as_posix()
    try:
        tree = ast.parse(source, filename=shown)
    except SyntaxError as exc:
        raise ValueError(f"SyntaxError in {shown}:{exc.lineno}: {exc.msg}") from exc

    lines = source.splitlines()
    imp = _collect_imports(tree)
    findings: list[Finding] = []
    parts_lower = [p.lower() for p in path.parts]
    is_dag_file = "dags" in parts_lower or path.name.startswith("dag_")
    is_state_file = any(tok in path.stem.lower() for tok in _STATE_FILE_TOKENS)
    is_raw_store_file = "raw_store" in path.stem.lower()

    def add_finding(rule: str, node: ast.AST, message: str) -> None:
        start, end = _node_span(node)
        for ln in range(start, end + 1):
            if rule in _disabled_rules_for_line(lines, ln):
                return
        findings.append(Finding(rule=rule, path=shown, line=start, end_line=end, message=message))

    # Module-wide check for UNBOUNDED_GZIP
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _is_gzip_decompress(node, imp):
            add_finding(
                RULE_UNBOUNDED_GZIP,
                node,
                "Direct gzip.decompress() is unbounded; use scrapers.base.safe_raw.safe_gzip_decompress",
            )

    top_stmts = [
        s for s in tree.body if not isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
    ]
    module_var_map = _collect_var_map(tuple(_iter_scope_nodes(top_stmts))) if is_dag_file else {}

    # Scope-aware checks for UNSAFE_BASH_TEMPLATE, UNCLOSED_RESOURCE, NON_ATOMIC_STATE_WRITE, RAW_PATH_TRAVERSAL
    for scope_node, stmts in _scope_blocks(tree):
        scope_nodes = tuple(_iter_scope_nodes(stmts))
        in_function = isinstance(scope_node, (ast.FunctionDef, ast.AsyncFunctionDef))
        scope_uses_flock = _scope_has_any_call(scope_nodes, frozenset({"flock"}))

        if is_dag_file or scope_uses_flock:
            if scope_node is tree and is_dag_file:
                combined_var_map = module_var_map
            else:
                local_var_map = _collect_var_map(scope_nodes)
                combined_var_map = {k: list(v) for k, v in module_var_map.items()}
                for k, vals in local_var_map.items():
                    combined_var_map.setdefault(k, []).extend(vals)
        else:
            combined_var_map = {}

        safe_wrapped = _collect_safe_wrapped_calls(scope_nodes) if in_function else set()
        temp_vars = _temp_path_vars(scope_nodes)
        path_vars = _path_vars_in_scope(scope_node, scope_nodes, imp)
        has_atomic_helper = _scope_has_atomic_state_helper(scope_nodes, path_vars, temp_vars, imp)
        has_safe_raw = _scope_has_any_call(scope_nodes, _SAFE_RAW_HELPERS) if is_raw_store_file else False
        sanitized_vars = (
            _sanitized_path_vars(scope_nodes, imp) if (is_raw_store_file and not has_safe_raw) else set()
        )

        for node in scope_nodes:
            if is_dag_file and isinstance(node, ast.Call) and _is_bash_operator_call(node, imp):
                for kw in node.keywords:
                    if kw.arg == "bash_command" and _contains_jinja(kw.value, combined_var_map):
                        add_finding(
                            RULE_UNSAFE_BASH_TEMPLATE,
                            node,
                            "BashOperator bash_command interpolates Jinja {{...}} directly; pass values via env=safe_dag_env({...})",
                        )
                        break

            if in_function and isinstance(node, ast.Call) and id(node) not in safe_wrapped:
                label = _is_resource_call(node, imp)
                if label:
                    add_finding(
                        RULE_UNCLOSED_RESOURCE,
                        node,
                        f"{label} created without 'with', finally close(), or managed_resource()",
                    )

            if not has_atomic_helper and isinstance(node, ast.Call):
                write_open_target = _extract_write_open_target(node)
                if write_open_target is not None:
                    is_tmp = isinstance(write_open_target, ast.Name) and write_open_target.id in temp_vars
                    is_lock = _is_flock_lock_target(write_open_target, scope_uses_flock, combined_var_map)
                    if not is_tmp and not is_lock and (is_state_file or _expr_hints_state(write_open_target)):
                        add_finding(
                            RULE_NON_ATOMIC_STATE_WRITE,
                            node,
                            "Direct write open() on state/checkpoint file without atomic replace; use scrapers.base.atomic_state",
                        )
                elif isinstance(node.func, ast.Attribute) and node.func.attr in {"write_text", "write_bytes"}:
                    target_obj = node.func.value
                    is_tmp = isinstance(target_obj, ast.Name) and target_obj.id in temp_vars
                    is_lock = _is_flock_lock_target(target_obj, scope_uses_flock, combined_var_map)
                    if not is_tmp and not is_lock and (is_state_file or _expr_hints_state(target_obj)):
                        add_finding(
                            RULE_NON_ATOMIC_STATE_WRITE,
                            node,
                            f"Direct .{node.func.attr}() on state/checkpoint file without atomic replace; use scrapers.base.atomic_state",
                        )

            if is_raw_store_file and not has_safe_raw:
                if isinstance(node, ast.Call) and _is_os_path_join(node, imp) and len(node.args) >= 2:
                    dynamic_args = [
                        arg
                        for arg in node.args[1:]
                        if not _is_safe_path_segment_expr(arg, sanitized_vars)
                    ]
                    if dynamic_args:
                        add_finding(
                            RULE_RAW_PATH_TRAVERSAL,
                            node,
                            "os.path.join() in raw_store uses unvalidated segment; use scrapers.base.safe_raw.safe_join_under()",
                        )
                elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
                    if _is_path_expr(node.left, path_vars, imp):
                        rhs = node.right
                        if not _is_safe_path_segment_expr(rhs, sanitized_vars):
                            add_finding(
                                RULE_RAW_PATH_TRAVERSAL,
                                node,
                                "Path '/' join in raw_store uses unvalidated segment; use scrapers.base.safe_raw.safe_join_under()",
                            )

    findings.sort(key=lambda f: (f.path, f.line, f.rule))
    return findings


def _git(repo_root: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "--no-pager", *args],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or "git command failed"
        raise RuntimeError(detail)
    return proc.stdout


def parse_diff_added_lines(diff_text: str) -> dict[str, set[int]]:
    """Parse ``git diff -U0`` output into ``{relative_path: {added_line_numbers}}``."""
    added: dict[str, set[int]] = {}
    current_path: str | None = None
    for raw_line in diff_text.splitlines():
        if raw_line.startswith("+++ "):
            target = raw_line[4:].strip()
            if target == "/dev/null":
                current_path = None
            elif target.startswith("b/"):
                current_path = target[2:]
            else:
                current_path = target
            if current_path:
                added.setdefault(current_path, set())
        elif current_path and raw_line.startswith("@@ "):
            match = _HUNK_RE.match(raw_line)
            if not match:
                continue
            start = int(match.group(1))
            count = int(match.group(2)) if match.group(2) is not None else 1
            if count > 0:
                added[current_path].update(range(start, start + count))
    return added


def _read_git_or_disk(repo_root: Path, rel_path: str, head_ref: str) -> str:
    if head_ref == "HEAD":
        return (repo_root / rel_path).read_text(encoding="utf-8")
    try:
        return _git(repo_root, "show", f"{head_ref}:{rel_path}")
    except RuntimeError:
        return (repo_root / rel_path).read_text(encoding="utf-8")


def audit_diff(
    repo_root: Path,
    base: str,
    head: str,
    *,
    all_lines: bool = False,
) -> tuple[int, list[Finding]]:
    """Audit changed/added files under scrapers/, dags/, deploy/, and scripts/ between *base* and *head*."""
    if not base or _ZERO_SHA_RE.match(base.strip()):
        return 0, []

    existing_roots = [root for root in DEFAULT_AUDIT_ROOTS if (repo_root / root).exists()]
    if not existing_roots:
        return 0, []

    diff_text = _git(
        repo_root,
        "diff",
        "-U0",
        "--no-renames",
        "--diff-filter=AM",
        f"{base}...{head}",
        "--",
        *existing_roots,
    )
    added_map = parse_diff_added_lines(diff_text)
    py_paths = sorted(p for p in added_map if p.endswith(".py") and "__pycache__" not in p)
    findings: list[Finding] = []
    for rel_path in py_paths:
        source = _read_git_or_disk(repo_root, rel_path, head)
        file_findings = analyze_source(Path(rel_path), source, display_path=rel_path)
        if all_lines:
            findings.extend(file_findings)
        else:
            changed_lines = added_map[rel_path]
            for item in file_findings:
                if any(ln in changed_lines for ln in range(item.line, item.end_line + 1)):
                    findings.append(item)
    return len(py_paths), findings


def audit_files(
    paths: Sequence[Path],
    *,
    repo_root: Path | None = None,
) -> tuple[int, list[Finding]]:
    """Audit explicit Python file paths in full."""
    checked = 0
    findings: list[Finding] = []
    for raw_path in paths:
        path = raw_path if raw_path.is_absolute() or repo_root is None else (repo_root / raw_path)
        if not path.is_file() or path.suffix != ".py" or "__pycache__" in path.parts:
            continue
        display = str(raw_path)
        if repo_root is not None:
            try:
                display = path.resolve().relative_to(repo_root.resolve()).as_posix()
            except ValueError:
                display = str(raw_path)
        source = path.read_text(encoding="utf-8")
        checked += 1
        findings.extend(analyze_source(Path(display), source, display_path=display))
    return checked, findings


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Static AST guardrails for scrapers/, dags/, deploy/, and scripts/."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--files", nargs="+", type=Path, help="Explicit Python files to inspect.")
    mode.add_argument("--base", help="Base git ref for three-dot diff ratchet.")
    parser.add_argument("--head", default="HEAD", help="Head git ref for --base mode (default: HEAD).")
    parser.add_argument(
        "--all-lines",
        action="store_true",
        help="Report all findings in modified files instead of filtering to changed lines.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=REPO_ROOT,
        help="Repository root (defaults to parent of scripts/).",
    )
    parser.add_argument("--check", action="store_true", help="Exit 1 if any finding is reported.")
    parser.add_argument("--json", action="store_true", help="Emit machine-readable JSON summary.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.files is not None:
            mode = "files"
            files_checked, findings = audit_files(args.files, repo_root=args.repo_root)
        else:
            mode = "diff-ratchet"
            files_checked, findings = audit_diff(
                args.repo_root, args.base, args.head, all_lines=args.all_lines
            )
    except RuntimeError as exc:
        print(f"ERROR: git failure: {exc}", file=sys.stderr)
        return 3
    except (OSError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 3

    if args.json:
        payload = {
            "mode": mode,
            "files_checked": files_checked,
            "findings": [asdict(item) for item in findings],
        }
        print(json.dumps(payload, indent=2))
    else:
        if findings:
            for item in findings:
                print(f"{item.path}:{item.line}: [{item.rule}] {item.message}")
        print(f"Checked {files_checked} Python file(s); findings={len(findings)}")

    if args.check and findings:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
