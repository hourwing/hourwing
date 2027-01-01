#!/usr/bin/env python3
"""AST static checker guarding against historical capture script failure classes.

Rules:
- CAP001: Shadowing an imported module binding (e.g. `import http.client` + `def http(...)`).
- CAP002: A `**kwargs` logger/file helper uses a positional-or-keyword file parameter
          (such as `def event(path, **data)`) without positional-only `/`.
- CAP003: Calling a function with `**mapping` where statically inferred keys collide
          with a positional-or-keyword parameter already supplied positionally.
- CAP004: Undefined global/free name reference (e.g. copied helper missing `utc_ms` import).
"""

from __future__ import annotations

import argparse
import ast
import builtins
from dataclasses import dataclass
import json
from pathlib import Path
import sys
from typing import Iterable

BUILTINS = frozenset(dir(builtins)) | {
    "__file__",
    "__name__",
    "__package__",
    "__spec__",
    "__doc__",
    "__loader__",
    "__cached__",
    "__annotations__",
    "__builtins__",
}

RISKY_KWARG_PARAM_NAMES = frozenset({
    "path",
    "file",
    "filename",
    "target",
    "log",
    "name",
    "url",
    "method",
    "stage",
    "status",
    "kind",
    "event",
    "data",
})

SKIP_DIR_NAMES = frozenset({
    ".git",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "target",
    "node_modules",
})


@dataclass(frozen=True)
class Finding:
    file: str
    line: int
    col: int
    code: str
    message: str

    def format_text(self) -> str:
        return f"{self.file}:{self.line}:{self.col}: {self.code} {self.message}"

    def to_dict(self) -> dict[str, object]:
        return {
            "file": self.file,
            "line": self.line,
            "col": self.col,
            "code": self.code,
            "message": self.message,
        }


@dataclass(frozen=True)
class FuncSig:
    name: str
    posonly_params: tuple[str, ...]
    pos_or_kw_params: tuple[str, ...]
    has_vararg: bool
    has_kwarg: bool
    line: int


def _extract_func_sig(node: ast.FunctionDef | ast.AsyncFunctionDef) -> FuncSig:
    args = node.args
    return FuncSig(
        name=node.name,
        posonly_params=tuple(arg.arg for arg in args.posonlyargs),
        pos_or_kw_params=tuple(arg.arg for arg in args.args),
        has_vararg=args.vararg is not None,
        has_kwarg=args.kwarg is not None,
        line=node.lineno,
    )


def _target_names(node: ast.AST) -> set[str]:
    names: set[str] = set()
    if isinstance(node, ast.Name):
        names.add(node.id)
    elif isinstance(node, (ast.Tuple, ast.List, ast.Starred)):
        for child in ast.iter_child_nodes(node):
            names.update(_target_names(child))
    return names


def _resolve_local_module(base_file: Path, module_name: str, level: int = 0) -> Path | None:
    anchor = base_file.parent
    if level > 1:
        for _ in range(level - 1):
            anchor = anchor.parent
    parts = [part for part in module_name.split(".") if part]
    if not parts:
        init_file = anchor / "__init__.py"
        return init_file if init_file.is_file() else None
    candidate = anchor.joinpath(*parts).with_suffix(".py")
    if candidate.is_file():
        return candidate
    pkg_init = anchor.joinpath(*parts) / "__init__.py"
    if pkg_init.is_file():
        return pkg_init
    return None


def _parse_module_file(path: Path) -> ast.Module | None:
    try:
        source = path.read_text(encoding="utf-8")
        return ast.parse(source, filename=str(path))
    except (OSError, SyntaxError, UnicodeDecodeError):
        return None


def _module_exported_names(path: Path, seen: set[Path] | None = None) -> tuple[set[str], bool]:
    """Return `(exported_names, complete)` for `from mod import *` resolution."""
    resolved = path.resolve()
    visited = set() if seen is None else seen
    if resolved in visited:
        return set(), True
    visited.add(resolved)
    tree = _parse_module_file(resolved)
    if tree is None:
        return set(), False
    names: set[str] = set()
    complete = True
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(stmt.name)
        elif isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                names.update(_target_names(target))
        elif isinstance(stmt, ast.AnnAssign):
            names.update(_target_names(stmt.target))
        elif isinstance(stmt, ast.Import):
            for alias in stmt.names:
                names.add(alias.asname or alias.name.split(".")[0])
        elif isinstance(stmt, ast.ImportFrom):
            if any(alias.name == "*" for alias in stmt.names):
                sub = _resolve_local_module(resolved, stmt.module or "", stmt.level)
                if sub is not None:
                    sub_names, sub_complete = _module_exported_names(sub, visited)
                    names.update(sub_names)
                    complete = complete and sub_complete
                else:
                    complete = False
            else:
                for alias in stmt.names:
                    names.add(alias.asname or alias.name)
    return names, complete


def _module_top_level_sigs(path: Path) -> dict[str, FuncSig]:
    tree = _parse_module_file(path)
    if tree is None:
        return {}
    sigs: dict[str, FuncSig] = {}
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            sigs[stmt.name] = _extract_func_sig(stmt)
    return sigs


def _find_attr_uses(tree: ast.AST, root_name: str, sub_attr: str | None = None) -> list[tuple[int, int, str]]:
    uses: list[tuple[int, int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == root_name:
            if sub_attr is None or node.attr == sub_attr:
                uses.append((node.lineno, node.col_offset + 1, f"{root_name}.{node.attr}"))
    return sorted(set(uses))


def _check_cap001_module_shadowing(file_label: str, tree: ast.Module) -> list[Finding]:
    findings: list[Finding] = []
    # bound_name -> (import_line, full_module, is_dotted_top_level, sub_attr)
    imported: dict[str, tuple[int, str, bool, str | None]] = {}

    for stmt in tree.body:
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                if alias.asname:
                    bound = alias.asname
                    imported[bound] = (stmt.lineno, alias.name, False, None)
                else:
                    parts = alias.name.split(".")
                    bound = parts[0]
                    is_dotted = len(parts) > 1
                    sub_attr = parts[1] if is_dotted else None
                    # Preserve dotted-import metadata if seen in multiple imports.
                    prev = imported.get(bound)
                    if prev is None or is_dotted:
                        imported[bound] = (stmt.lineno, alias.name, is_dotted, sub_attr)

    # Check top-level redefinitions of imported module bindings.
    for stmt in tree.body:
        redefs: list[tuple[str, int, int, str]] = []
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            redefs.append((stmt.name, stmt.lineno, stmt.col_offset + 1, f"def {stmt.name}"))
        elif isinstance(stmt, ast.ClassDef):
            redefs.append((stmt.name, stmt.lineno, stmt.col_offset + 1, f"class {stmt.name}"))
        elif isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                for name in _target_names(target):
                    redefs.append((name, stmt.lineno, stmt.col_offset + 1, f"assignment to {name}"))
        elif isinstance(stmt, ast.AnnAssign) and stmt.value is not None:
            for name in _target_names(stmt.target):
                redefs.append((name, stmt.lineno, stmt.col_offset + 1, f"assignment to {name}"))

        for name, line, col, kind_desc in redefs:
            if name not in imported:
                continue
            imp_line, full_mod, is_dotted, sub_attr = imported[name]
            attr_uses = _find_attr_uses(tree, name, sub_attr if is_dotted else None)
            if is_dotted or attr_uses:
                ref_note = ""
                if attr_uses:
                    first_line, _, first_expr = attr_uses[0]
                    ref_note = f"; `{first_expr}` accessed at line {first_line}"
                findings.append(
                    Finding(
                        file=file_label,
                        line=line,
                        col=col,
                        code="CAP001",
                        message=(
                            f"{kind_desc} shadows imported module `{full_mod}` "
                            f"(imported at line {imp_line}){ref_note}"
                        ),
                    )
                )

    # Check local parameter/variable shadowing of dotted imports when `pkg.sub` is accessed in same scope.
    dotted_imports = {name: meta for name, meta in imported.items() if meta[2]}
    if dotted_imports:
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            local_defs: dict[str, tuple[int, int]] = {}
            for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                local_defs.setdefault(arg.arg, (arg.lineno, arg.col_offset + 1))
            if node.args.vararg:
                local_defs.setdefault(node.args.vararg.arg, (node.args.vararg.lineno, node.args.vararg.col_offset + 1))
            if node.args.kwarg:
                local_defs.setdefault(node.args.kwarg.arg, (node.args.kwarg.lineno, node.args.kwarg.col_offset + 1))
            for sub in _iter_same_scope_nodes(node.body):
                if isinstance(sub, ast.Assign):
                    for target in sub.targets:
                        for nm in _target_names(target):
                            local_defs.setdefault(nm, (sub.lineno, sub.col_offset + 1))
                elif isinstance(sub, ast.AnnAssign) and sub.value is not None:
                    for nm in _target_names(sub.target):
                        local_defs.setdefault(nm, (sub.lineno, sub.col_offset + 1))
                elif isinstance(sub, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    local_defs.setdefault(sub.name, (sub.lineno, sub.col_offset + 1))

            for name, (imp_line, full_mod, _, sub_attr) in dotted_imports.items():
                if name not in local_defs:
                    continue
                uses = _find_attr_uses(node, name, sub_attr)
                if uses:
                    def_line, def_col = local_defs[name]
                    ref_line, _, ref_expr = uses[0]
                    findings.append(
                        Finding(
                            file=file_label,
                            line=def_line,
                            col=def_col,
                            code="CAP001",
                            message=(
                                f"local `{name}` in `{node.name}` shadows imported module `{full_mod}` "
                                f"(imported at line {imp_line}); `{ref_expr}` accessed at line {ref_line}"
                            ),
                        )
                    )

    return findings


def _param_used_as_file_or_path(func: ast.FunctionDef | ast.AsyncFunctionDef, param_name: str) -> bool:
    for node in ast.walk(func):
        if isinstance(node, ast.Call):
            if (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in {"open", "write_text", "write_bytes", "read_text", "read_bytes", "mkdir"}
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == param_name
            ):
                return True
            if (
                isinstance(node.func, ast.Name)
                and node.func.id in {"open", "Path"}
                and node.args
                and isinstance(node.args[0], ast.Name)
                and node.args[0].id == param_name
            ):
                return True
    return False


def _check_cap002_kwargs_path_param(file_label: str, tree: ast.Module) -> list[Finding]:
    findings: list[Finding] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.args.kwarg is None or not node.args.args:
            continue
        for idx, arg in enumerate(node.args.args):
            if idx == 0 and arg.arg in {"self", "cls"}:
                continue
            if arg.arg in RISKY_KWARG_PARAM_NAMES and _param_used_as_file_or_path(node, arg.arg):
                findings.append(
                    Finding(
                        file=file_label,
                        line=node.lineno,
                        col=node.col_offset + 1,
                        code="CAP002",
                        message=(
                            f"function `{node.name}` accepts `**{node.args.kwarg.arg}` with non-positional-only "
                            f"file parameter `{arg.arg}`; mark it positional-only (`{arg.arg}, /`) "
                            f"to prevent `multiple values for argument '{arg.arg}'` when unpacking records"
                        ),
                    )
                )
    return findings


def _dict_keys_from_expr(
    expr: ast.AST,
    var_keys: dict[str, set[str]],
    kwarg_name: str | None,
    kwarg_keys: set[str],
) -> set[str]:
    keys: set[str] = set()
    if isinstance(expr, ast.Dict):
        for key, value in zip(expr.keys, expr.values):
            if key is None:
                keys.update(_dict_keys_from_expr(value, var_keys, kwarg_name, kwarg_keys))
            elif isinstance(key, ast.Constant) and isinstance(key.value, str):
                keys.add(key.value)
    elif isinstance(expr, ast.Call) and isinstance(expr.func, ast.Name) and expr.func.id == "dict":
        for kw in expr.keywords:
            if kw.arg is None:
                keys.update(_dict_keys_from_expr(kw.value, var_keys, kwarg_name, kwarg_keys))
            else:
                keys.add(kw.arg)
    elif isinstance(expr, ast.Name):
        if kwarg_name is not None and expr.id == kwarg_name:
            keys.update(kwarg_keys)
        keys.update(var_keys.get(expr.id, set()))
    elif isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.BitOr):
        keys.update(_dict_keys_from_expr(expr.left, var_keys, kwarg_name, kwarg_keys))
        keys.update(_dict_keys_from_expr(expr.right, var_keys, kwarg_name, kwarg_keys))
    return keys


def _collect_call_keyword_names(tree: ast.Module) -> dict[str, set[str]]:
    """Map function name -> set of explicit keyword argument names passed anywhere in the module."""
    call_kws: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        callee: str | None = None
        if isinstance(node.func, ast.Name):
            callee = node.func.id
        elif isinstance(node.func, ast.Attribute):
            callee = node.func.attr
        if callee is None:
            continue
        for kw in node.keywords:
            if kw.arg is not None:
                call_kws.setdefault(callee, set()).add(kw.arg)
    return call_kws


def _resolve_visible_sigs(file_path: Path, tree: ast.Module) -> tuple[dict[str, FuncSig], dict[tuple[str, str], FuncSig]]:
    local_sigs: dict[str, FuncSig] = {}
    attr_sigs: dict[tuple[str, str], FuncSig] = {}

    for stmt in tree.body:
        if isinstance(stmt, ast.ImportFrom):
            mod_file = _resolve_local_module(file_path, stmt.module or "", stmt.level)
            if mod_file is None:
                continue
            mod_sigs = _module_top_level_sigs(mod_file)
            for alias in stmt.names:
                if alias.name == "*":
                    local_sigs.update(mod_sigs)
                elif alias.name in mod_sigs:
                    local_sigs[alias.asname or alias.name] = mod_sigs[alias.name]
        elif isinstance(stmt, ast.Import):
            for alias in stmt.names:
                mod_file = _resolve_local_module(file_path, alias.name, 0)
                if mod_file is None:
                    continue
                bound = alias.asname or alias.name.split(".")[0]
                for fn_name, sig in _module_top_level_sigs(mod_file).items():
                    attr_sigs[(bound, fn_name)] = sig

    # Same-module definitions override imports.
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            local_sigs[stmt.name] = _extract_func_sig(stmt)

    return local_sigs, attr_sigs


def _check_cap003_unpack_collisions(file_label: str, file_path: Path, tree: ast.Module) -> list[Finding]:
    findings: list[Finding] = []
    local_sigs, attr_sigs = _resolve_visible_sigs(file_path, tree)
    call_kws = _collect_call_keyword_names(tree)

    scopes: list[tuple[list[ast.stmt], str | None, set[str]]] = [(tree.body, None, set())]
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            kwarg_name = node.args.kwarg.arg if node.args.kwarg else None
            kwarg_keys = call_kws.get(node.name, set()) if kwarg_name else set()
            scopes.append((node.body, kwarg_name, kwarg_keys))

    seen_reports: set[tuple[int, int, str]] = set()
    for stmts, kwarg_name, kwarg_keys in scopes:
        var_keys: dict[str, set[str]] = {}
        for node in _iter_same_scope_nodes(stmts):
            if isinstance(node, ast.Assign):
                inferred = _dict_keys_from_expr(node.value, var_keys, kwarg_name, kwarg_keys)
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        var_keys[target.id] = set(inferred)
                    elif (
                        isinstance(target, ast.Subscript)
                        and isinstance(target.value, ast.Name)
                        and isinstance(target.slice, ast.Constant)
                        and isinstance(target.slice.value, str)
                    ):
                        var_keys.setdefault(target.value.id, set()).add(target.slice.value)
            elif isinstance(node, ast.AnnAssign) and node.value is not None and isinstance(node.target, ast.Name):
                var_keys[node.target.id] = _dict_keys_from_expr(node.value, var_keys, kwarg_name, kwarg_keys)
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "update"
                and isinstance(node.func.value, ast.Name)
            ):
                target_set = var_keys.setdefault(node.func.value.id, set())
                for kw in node.keywords:
                    if kw.arg is None:
                        target_set.update(_dict_keys_from_expr(kw.value, var_keys, kwarg_name, kwarg_keys))
                    else:
                        target_set.add(kw.arg)
                if node.args:
                    target_set.update(_dict_keys_from_expr(node.args[0], var_keys, kwarg_name, kwarg_keys))

            if isinstance(node, ast.Call) and any(kw.arg is None for kw in node.keywords):
                sig: FuncSig | None = None
                callee_desc = ""
                if isinstance(node.func, ast.Name) and node.func.id in local_sigs:
                    sig = local_sigs[node.func.id]
                    callee_desc = node.func.id
                elif (
                    isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name)
                    and (node.func.value.id, node.func.attr) in attr_sigs
                ):
                    sig = attr_sigs[(node.func.value.id, node.func.attr)]
                    callee_desc = f"{node.func.value.id}.{node.func.attr}"
                if sig is None:
                    continue

                pos_count = len(node.args)
                if any(isinstance(arg, ast.Starred) for arg in node.args):
                    continue
                bound_pos_or_kw: set[str] = set()
                posonly_len = len(sig.posonly_params)
                if pos_count > posonly_len:
                    overlap = min(pos_count - posonly_len, len(sig.pos_or_kw_params))
                    bound_pos_or_kw.update(sig.pos_or_kw_params[:overlap])
                for kw in node.keywords:
                    if kw.arg is not None:
                        bound_pos_or_kw.add(kw.arg)
                if not bound_pos_or_kw:
                    continue

                unpacked_keys: set[str] = set()
                for kw in node.keywords:
                    if kw.arg is None:
                        unpacked_keys.update(_dict_keys_from_expr(kw.value, var_keys, kwarg_name, kwarg_keys))

                collisions = sorted(bound_pos_or_kw & unpacked_keys)
                for conflict in collisions:
                    key = (node.lineno, node.col_offset + 1, conflict)
                    if key in seen_reports:
                        continue
                    seen_reports.add(key)
                    findings.append(
                        Finding(
                            file=file_label,
                            line=node.lineno,
                            col=node.col_offset + 1,
                            code="CAP003",
                            message=(
                                f"call to `{callee_desc}` unpacks `**` mapping containing key `{conflict}` "
                                f"which collides with already-bound parameter `{conflict}`"
                            ),
                        )
                    )

    return findings


def _iter_same_scope_nodes(stmts: Iterable[ast.AST]) -> Iterable[ast.AST]:
    """Walk AST nodes without descending into nested function/class/lambda bodies."""
    stack = list(reversed(list(stmts)))
    while stack:
        node = stack.pop()
        yield node
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            continue
        children = list(ast.iter_child_nodes(node))
        stack.extend(reversed(children))


def _has_future_annotations(tree: ast.Module) -> bool:
    for stmt in tree.body:
        if isinstance(stmt, ast.ImportFrom) and stmt.module == "__future__":
            if any(alias.name == "annotations" for alias in stmt.names):
                return True
        elif isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
            continue
        else:
            break
    return False


def _collect_local_bindings(stmts: Iterable[ast.AST]) -> tuple[set[str], set[str], set[str]]:
    """Collect `(assigned, globals_decl, nonlocals_decl)` in a single lexical scope."""
    assigned: set[str] = set()
    globals_decl: set[str] = set()
    nonlocals_decl: set[str] = set()

    for node in _iter_same_scope_nodes(stmts):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            assigned.add(node.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assigned.add(alias.asname or alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name != "*":
                    assigned.add(alias.asname or alias.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                assigned.update(_target_names(target))
        elif isinstance(node, ast.AnnAssign):
            assigned.update(_target_names(node.target))
        elif isinstance(node, ast.AugAssign):
            assigned.update(_target_names(node.target))
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            assigned.update(_target_names(node.target))
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                if item.optional_vars is not None:
                    assigned.update(_target_names(item.optional_vars))
        elif isinstance(node, ast.ExceptHandler):
            if node.name:
                assigned.add(node.name)
        elif isinstance(node, ast.NamedExpr):
            assigned.add(node.target.id)
        elif isinstance(node, ast.Global):
            globals_decl.update(node.names)
        elif isinstance(node, ast.Nonlocal):
            nonlocals_decl.update(node.names)
        elif isinstance(node, ast.MatchAs) and node.name:
            assigned.add(node.name)
        elif isinstance(node, ast.MatchStar) and node.name:
            assigned.add(node.name)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            assigned.add(node.rest)

    return assigned - globals_decl - nonlocals_decl, globals_decl, nonlocals_decl


def _collect_all_global_names(tree: ast.Module, file_path: Path) -> tuple[set[str], bool]:
    """Return `(module_globals, can_check_undefined)`."""
    module_names: set[str] = set()
    can_check = True

    top_assigned, _, _ = _collect_local_bindings(tree.body)
    module_names.update(top_assigned)

    for node in ast.walk(tree):
        if isinstance(node, ast.Global):
            module_names.update(node.names)

    for stmt in tree.body:
        if isinstance(stmt, ast.ImportFrom) and any(alias.name == "*" for alias in stmt.names):
            mod_file = _resolve_local_module(file_path, stmt.module or "", stmt.level)
            if mod_file is None:
                can_check = False
            else:
                exported, complete = _module_exported_names(mod_file)
                module_names.update(exported)
                can_check = can_check and complete

    return module_names, can_check


def _check_cap004_undefined_names(file_label: str, file_path: Path, tree: ast.Module) -> list[Finding]:
    module_globals, can_check = _collect_all_global_names(tree, file_path)
    if not can_check:
        return []

    future_annotations = _has_future_annotations(tree)
    findings: list[Finding] = []
    reported: set[tuple[int, int, str]] = set()

    def report_undef(node: ast.Name, in_finally: bool) -> None:
        key = (node.lineno, node.col_offset + 1, node.id)
        if key in reported:
            return
        reported.add(key)
        suffix = " (inside `finally:` block, which can mask the first exception)" if in_finally else ""
        findings.append(
            Finding(
                file=file_label,
                line=node.lineno,
                col=node.col_offset + 1,
                code="CAP004",
                message=f"undefined name `{node.id}`{suffix}",
            )
        )

    def is_defined(name: str, scopes: list[set[str]]) -> bool:
        if name in BUILTINS or name in module_globals:
            return True
        return any(name in scope for scope in scopes)

    def visit_expr(node: ast.AST | None, scopes: list[set[str]], in_finally: bool) -> None:
        if node is None:
            return
        if isinstance(node, ast.Name):
            if isinstance(node.ctx, ast.Load) and not is_defined(node.id, scopes):
                report_undef(node, in_finally)
            return
        if isinstance(node, ast.Lambda):
            for default in (*node.args.defaults, *node.args.kw_defaults):
                visit_expr(default, scopes, in_finally)
            params = {arg.arg for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)}
            if node.args.vararg:
                params.add(node.args.vararg.arg)
            if node.args.kwarg:
                params.add(node.args.kwarg.arg)
            visit_expr(node.body, [*scopes, params], in_finally)
            return
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)):
            comp_scope: set[str] = set()
            comp_scopes = [*scopes, comp_scope]
            for idx, gen in enumerate(node.generators):
                visit_expr(gen.iter, scopes if idx == 0 else comp_scopes, in_finally)
                comp_scope.update(_target_names(gen.target))
                for cond in gen.ifs:
                    visit_expr(cond, comp_scopes, in_finally)
            if isinstance(node, ast.DictComp):
                visit_expr(node.key, comp_scopes, in_finally)
                visit_expr(node.value, comp_scopes, in_finally)
            else:
                visit_expr(node.elt, comp_scopes, in_finally)
            return
        if isinstance(node, ast.NamedExpr):
            visit_expr(node.value, scopes, in_finally)
            return
        for child in ast.iter_child_nodes(node):
            visit_expr(child, scopes, in_finally)

    def visit_stmts(stmts: list[ast.stmt], scopes: list[set[str]], in_finally: bool) -> None:
        for stmt in stmts:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for dec in stmt.decorator_list:
                    visit_expr(dec, scopes, in_finally)
                for default in (*stmt.args.defaults, *stmt.args.kw_defaults):
                    visit_expr(default, scopes, in_finally)
                if not future_annotations:
                    for arg in (*stmt.args.posonlyargs, *stmt.args.args, *stmt.args.kwonlyargs):
                        visit_expr(arg.annotation, scopes, in_finally)
                    if stmt.args.vararg:
                        visit_expr(stmt.args.vararg.annotation, scopes, in_finally)
                    if stmt.args.kwarg:
                        visit_expr(stmt.args.kwarg.annotation, scopes, in_finally)
                    visit_expr(stmt.returns, scopes, in_finally)
                local_vars, _, _ = _collect_local_bindings(stmt.body)
                params = {arg.arg for arg in (*stmt.args.posonlyargs, *stmt.args.args, *stmt.args.kwonlyargs)}
                if stmt.args.vararg:
                    params.add(stmt.args.vararg.arg)
                if stmt.args.kwarg:
                    params.add(stmt.args.kwarg.arg)
                visit_stmts(stmt.body, [*scopes, params | local_vars], in_finally)
            elif isinstance(stmt, ast.ClassDef):
                for dec in stmt.decorator_list:
                    visit_expr(dec, scopes, in_finally)
                for base in stmt.bases:
                    visit_expr(base, scopes, in_finally)
                for kw in stmt.keywords:
                    visit_expr(kw.value, scopes, in_finally)
                class_vars, _, _ = _collect_local_bindings(stmt.body)
                # Class namespace is visible to class-body statements, not nested methods;
                # passing it only for class-level expressions avoids false negatives while
                # handling class attributes referenced inside the class body.
                visit_class_body(stmt.body, scopes, class_vars, in_finally)
            elif isinstance(stmt, ast.Try):
                visit_stmts(stmt.body, scopes, in_finally)
                for handler in stmt.handlers:
                    visit_expr(handler.type, scopes, in_finally)
                    h_scopes = [*scopes, {handler.name}] if handler.name else scopes
                    visit_stmts(handler.body, h_scopes, in_finally)
                visit_stmts(stmt.orelse, scopes, in_finally)
                visit_stmts(stmt.finalbody, scopes, True)
            elif isinstance(stmt, (ast.If, ast.While)):
                visit_expr(stmt.test, scopes, in_finally)
                visit_stmts(stmt.body, scopes, in_finally)
                visit_stmts(stmt.orelse, scopes, in_finally)
            elif isinstance(stmt, (ast.For, ast.AsyncFor)):
                visit_expr(stmt.iter, scopes, in_finally)
                visit_stmts(stmt.body, scopes, in_finally)
                visit_stmts(stmt.orelse, scopes, in_finally)
            elif isinstance(stmt, (ast.With, ast.AsyncWith)):
                for item in stmt.items:
                    visit_expr(item.context_expr, scopes, in_finally)
                visit_stmts(stmt.body, scopes, in_finally)
            elif isinstance(stmt, ast.AnnAssign):
                if not future_annotations:
                    visit_expr(stmt.annotation, scopes, in_finally)
                visit_expr(stmt.value, scopes, in_finally)
                if not isinstance(stmt.target, ast.Name):
                    visit_expr(stmt.target, scopes, in_finally)
            elif isinstance(stmt, ast.Assign):
                visit_expr(stmt.value, scopes, in_finally)
                for target in stmt.targets:
                    if not isinstance(target, ast.Name):
                        visit_expr(target, scopes, in_finally)
            elif isinstance(stmt, ast.AugAssign):
                visit_expr(stmt.target, scopes, in_finally)
                visit_expr(stmt.value, scopes, in_finally)
            elif isinstance(stmt, (ast.Import, ast.ImportFrom, ast.Global, ast.Nonlocal, ast.Pass, ast.Break, ast.Continue)):
                continue
            elif isinstance(stmt, ast.Match):
                visit_expr(stmt.subject, scopes, in_finally)
                for case in stmt.cases:
                    pat_names = _pattern_names(case.pattern)
                    case_scopes = [*scopes, pat_names] if pat_names else scopes
                    visit_expr(case.guard, case_scopes, in_finally)
                    visit_stmts(case.body, case_scopes, in_finally)
            else:
                visit_expr(stmt, scopes, in_finally)

    def visit_class_body(
        stmts: list[ast.stmt],
        enclosing_scopes: list[set[str]],
        class_vars: set[str],
        in_finally: bool,
    ) -> None:
        class_scopes = [*enclosing_scopes, class_vars]
        for stmt in stmts:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                # Method decorators/defaults see class scope, but method body sees enclosing scope.
                for dec in stmt.decorator_list:
                    visit_expr(dec, class_scopes, in_finally)
                for default in (*stmt.args.defaults, *stmt.args.kw_defaults):
                    visit_expr(default, class_scopes, in_finally)
                if not future_annotations:
                    for arg in (*stmt.args.posonlyargs, *stmt.args.args, *stmt.args.kwonlyargs):
                        visit_expr(arg.annotation, class_scopes, in_finally)
                    visit_expr(stmt.returns, class_scopes, in_finally)
                local_vars, _, _ = _collect_local_bindings(stmt.body)
                params = {arg.arg for arg in (*stmt.args.posonlyargs, *stmt.args.args, *stmt.args.kwonlyargs)}
                if stmt.args.vararg:
                    params.add(stmt.args.vararg.arg)
                if stmt.args.kwarg:
                    params.add(stmt.args.kwarg.arg)
                visit_stmts(stmt.body, [*enclosing_scopes, params | local_vars], in_finally)
            else:
                visit_stmts([stmt], class_scopes, in_finally)

    visit_stmts(tree.body, [module_globals], False)
    return findings


def _pattern_names(pattern: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(pattern):
        if isinstance(node, ast.MatchAs) and node.name:
            names.add(node.name)
        elif isinstance(node, ast.MatchStar) and node.name:
            names.add(node.name)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            names.add(node.rest)
    return names


def check_file(path: Path, *, display_path: str | None = None) -> list[Finding]:
    file_path = Path(path).resolve()
    label = display_path or str(path)
    try:
        source = file_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        return [Finding(file=label, line=1, col=1, code="CAP000", message=f"unable to read file: {exc}")]
    try:
        tree = ast.parse(source, filename=str(file_path))
    except SyntaxError as exc:
        return [
            Finding(
                file=label,
                line=exc.lineno or 1,
                col=exc.offset or 1,
                code="CAP000",
                message=f"syntax error: {exc.msg}",
            )
        ]

    findings: list[Finding] = []
    findings.extend(_check_cap001_module_shadowing(label, tree))
    findings.extend(_check_cap002_kwargs_path_param(label, tree))
    findings.extend(_check_cap003_unpack_collisions(label, file_path, tree))
    findings.extend(_check_cap004_undefined_names(label, file_path, tree))
    findings.sort(key=lambda item: (item.line, item.col, item.code))
    return findings


def iter_python_files(targets: Iterable[Path]) -> list[Path]:
    files: list[Path] = []
    seen: set[Path] = set()
    for target in targets:
        p = Path(target)
        if p.is_file() and p.suffix == ".py":
            resolved = p.resolve()
            if resolved not in seen:
                seen.add(resolved)
                files.append(p)
        elif p.is_dir():
            for candidate in sorted(p.rglob("*.py")):
                if any(part in SKIP_DIR_NAMES for part in candidate.parts):
                    continue
                resolved = candidate.resolve()
                if resolved not in seen:
                    seen.add(resolved)
                    files.append(candidate)
        else:
            raise FileNotFoundError(f"target path does not exist: {target}")
    return files


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("paths", nargs="+", type=Path, help="Python files or directories to inspect")
    parser.add_argument("--json", action="store_true", help="Emit machine-readable JSON findings")
    args = parser.parse_args(argv)

    try:
        files = iter_python_files(args.paths)
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    all_findings: list[Finding] = []
    for file_path in files:
        all_findings.extend(check_file(file_path, display_path=str(file_path)))

    if args.json:
        print(
            json.dumps(
                {
                    "checked_files": len(files),
                    "finding_count": len(all_findings),
                    "findings": [item.to_dict() for item in all_findings],
                },
                indent=2,
            )
        )
    else:
        for item in all_findings:
            print(item.format_text())
        if all_findings:
            print(
                f"capture check failed: {len(all_findings)} finding(s) across {len(files)} file(s)",
                file=sys.stderr,
            )
        else:
            print(f"capture check passed: 0 findings across {len(files)} file(s)")

    return 1 if all_findings else 0


if __name__ == "__main__":
    raise SystemExit(main())
