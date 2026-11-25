#
# Copyright 2026 Tabsdata Inc.
#

"""Tests for code/.pyi generation."""

import ast
import subprocess
import sys
from pathlib import Path

import pytest

import tabsdatax.generator.tableframe.engine.generate as generate
from tabsdatax.generator.tableframe.engine.generate import perform
from tabsdatax.generator.tableframe.model.model import Report, Symbol

ROOT = "pkg.wrap"


@pytest.fixture
def main_root(tmp_path):
    # Mirror the Maven source layout the generator expects: the package tree
    # lives under `src/main/python`, so both the test-root derivation (main ->
    # utest) and the namespace-init walk (anchored on the `python` segment)
    # resolve as they do in a real run.
    return tmp_path / "src" / "main" / "python"


def _report():
    return Report(
        polars_version="1.41.0",
        root_module=ROOT,
        symbols=[
            # TableFrame (root / __init__.py)
            Symbol(
                "LazyFrame.filter",
                "polars.lazyframe.frame.LazyFrame.filter",
                ROOT,
                "TableFrame",
                "(self, *predicates)",
                "LazyFrame",
                False,
                hook_name="-",
            ),
            Symbol(
                "LazyFrame.select",
                "polars.lazyframe.frame.LazyFrame.select",
                ROOT,
                "TableFrame",
                "(self, *exprs)",
                "LazyFrame",
                False,
                hook_name="project",
            ),
            Symbol(
                "LazyFrame.with_columns",
                "polars.lazyframe.frame.LazyFrame.with_columns",
                ROOT,
                "TableFrame",
                "(self, *exprs)",
                "LazyFrame",
                False,
                hook_name="project",
            ),
            Symbol(
                "LazyFrame.join",
                "polars.lazyframe.frame.LazyFrame.join",
                ROOT,
                "TableFrame",
                "(self, other)",
                "LazyFrame",
                False,
                hook_name="join",
            ),
            Symbol(
                "LazyFrame.group_by",
                "polars.lazyframe.frame.LazyFrame.group_by",
                ROOT,
                "TableFrame",
                "(self, *by)",
                "LazyGroupBy",
                False,
                hook_name="group_by",
            ),
            Symbol(
                "LazyFrame.drop",
                "polars.lazyframe.frame.LazyFrame.drop",
                ROOT,
                "TableFrame",
                "(self, *columns)",
                "LazyFrame",
                False,
                hook_name="drop",
            ),
            Symbol(
                "LazyFrame.rename",
                "polars.lazyframe.frame.LazyFrame.rename",
                ROOT,
                "TableFrame",
                "(self, mapping)",
                "LazyFrame",
                False,
                hook_name="rename",
            ),
            Symbol(
                "LazyFrame.schema",
                "polars.lazyframe.frame.LazyFrame.schema",
                ROOT,
                "TableFrame",
                "(self)",
                "Schema",
                True,
                hook_name="-",
            ),
            # LazyGroupBy (group_by.py)
            Symbol(
                "LazyGroupBy.agg",
                "polars.lazyframe.group_by.LazyGroupBy.agg",
                f"{ROOT}.group_by",
                "LazyGroupBy",
                "(self, *aggs)",
                "LazyFrame",
                False,
                hook_name="agg",
            ),
            # value class + function
            Symbol(
                "Expr.alias",
                "polars.expr.expr.Expr.alias",
                f"{ROOT}.expr",
                "Expr",
                "(self, name: 'str') -> 'Expr'",
                "Expr",
                False,
            ),
            Symbol(
                "Expr.__mul__",
                "polars.expr.expr.Expr.__mul__",
                f"{ROOT}.expr",
                "Expr",
                "(self, other)",
                "Expr",
                False,
            ),
            Symbol(
                "functions.col",
                "polars.functions.col.Col",
                f"{ROOT}.functions",
                None,
                "(name: 'str') -> 'Expr'",
                "Expr",
                False,
            ),
        ],
    )


def test_all_modules_generated(main_root):
    result = perform(_report(), ROOT, str(main_root))
    base = main_root / "pkg" / "wrap"
    names = {p.name for p in base.glob("*.py")}
    # datatypes.py is always emitted (aliased leaf types), independent of the report
    assert names == {
        "__init__.py",
        "group_by.py",
        "expr.py",
        "functions.py",
        "datatypes.py",
    }
    assert result.deferred == {}


def test_datatypes_module_aliases_passthrough_and_allowlist(main_root):
    perform(_report(), ROOT, str(main_root))
    dt = (main_root / "pkg" / "wrap" / "datatypes.py").read_text()
    assert "import polars as pl" in dt
    assert (
        "from pkg.wrap._core.translate import "
        "register_passthrough, register_type_validator"
    ) in dt
    assert "Int64 = pl.Int64" in dt and "String = pl.String" in dt
    assert "DataType = pl.DataType" in dt
    assert "ColumnDataType: TypeAlias = DataType | type[DataType]" in dt
    assert "_ALLOWED_TYPES = [" in dt and "    Int64," in dt
    allowed = dt.split("_ALLOWED_TYPES = [", 1)[1].split("]", 1)[0]
    for name in ("Extension", "BaseExtension", "Object", "Unknown"):
        assert f"{name} = pl.{name}" in dt
        assert f"    # {name},  # Banned: a stored table cannot hold it" in allowed
    assert "def _valid_type(dtype):" in dt
    assert "register_passthrough(pl.DataType)" in dt
    assert "register_type_validator(_valid_type)" in dt
    # the __init__ loop imports it so passthrough/validator register on
    # `import pkg.wrap`
    init = (main_root / "pkg" / "wrap" / "__init__.py").read_text()
    assert '"datatypes"' in init


def test_tableframe_has_hooks_and_augmenting_ops(main_root):
    perform(_report(), ROOT, str(main_root))
    text = (main_root / "pkg" / "wrap" / "__init__.py").read_text()  # ruff-formatted
    assert "class TableFrame(EngineFrame):" in text
    # every op routes through compute (no policy in generated code)
    assert "from pkg.wrap._core.hooks import compute" in text
    # augmenting ops route through compute with their params + call thunk
    assert "def join(" in text and 'how="inner"' in text
    assert '"join",\n            (self, other),' in text
    assert "call=lambda left, right: left.join(" in text
    assert "def select(self, *exprs, **named_exprs):" in text
    assert '"replace_all": True' in text  # select replaces
    assert '"select",\n            (self,),' in text
    assert "def with_columns(self, *exprs, **named_exprs):" in text
    assert (
        "return LazyGroupBy(self._lf.group_by(*u_by, **u_named), self, (u_by, u_named))"
        in text
    )
    # transparent LazyFrame op: routed through compute with empty params
    assert '"filter", (self,), {}, ' in text
    assert "call=lambda lf: lf.filter(*u_args, **u_kwargs)" in text
    # schema properties delegate to the EngineFrame get_* method of their name
    assert "return self.get_schema()" in text


def test_drop_and_rename_dispatch_hooks(main_root):
    perform(_report(), ROOT, str(main_root))
    init = (main_root / "pkg" / "wrap" / "__init__.py").read_text()
    assert "def drop(self, *columns, **kwargs):" in init
    assert "u_columns = hide_internal_patterns(unwrap(columns))" in init
    assert '"drop",\n            (self,),\n            {"columns": u_columns},' in init
    assert "call=lambda lf: lf.drop(*u_columns, **u_kwargs)" in init
    assert "def rename(self, mapping, *args, **kwargs):" in init
    assert '"rename",\n            (self,),\n' in init
    assert '{"mapping": u_mapping},' in init
    assert "call=lambda lf: lf.rename(u_mapping, *u_args, **u_kwargs)" in init


def test_lazygroupby_agg(main_root):
    perform(_report(), ROOT, str(main_root))
    text = (main_root / "pkg" / "wrap" / "group_by.py").read_text()
    assert "class LazyGroupBy:" in text
    assert "def agg(self, *aggs, **named_aggs):" in text
    assert "by, named_by = self._by" in text
    assert '"agg",\n            (self._parent,),' in text
    assert 'system = _system_aggregations("agg")' in text
    assert "call=lambda *_: self._lgb.agg(*u_args, *system, **u_named)" in text


def test_value_class_still_transparent(main_root):
    perform(_report(), ROOT, str(main_root))
    expr = (main_root / "pkg" / "wrap" / "expr.py").read_text()
    assert "@register(_PlExpr)" in expr
    assert "return wrap(self._inner.alias(*unwrap(args), **unwrap(kwargs)))" in expr


def test_col_hides_the_internal_columns_from_pattern_selections(main_root):
    perform(_report(), ROOT, str(main_root))
    funcs = (main_root / "pkg" / "wrap" / "functions.py").read_text()
    assert "_engine.column.selection import hide_internal_columns" in funcs
    assert "return wrap(hide_internal_columns(selection, u_args))" in funcs


def test_generates_core_runtime(main_root):
    perform(_report(), ROOT, str(main_root))
    core = main_root / "pkg" / "wrap" / "_core"
    assert {p.name for p in core.glob("*.py")} == {
        "base.py",
        "translate.py",
        "hooks.py",
    }
    hooks = (core / "hooks.py").read_text()
    assert "from pkg.wrap import TableFrame" in hooks  # root module substituted
    assert "__ROOT_MODULE__" not in hooks
    assert (core / "base.py").read_text().splitlines()[0].startswith("# Copyright ")


def test_hooks_module_has_per_op_typed_params(main_root):
    perform(_report(), ROOT, str(main_root))
    hooks = (main_root / "pkg" / "wrap" / "_core" / "hooks.py").read_text()
    assert "__HOOK_TYPES__" not in hooks  # placeholder substituted
    # one TypedDict per distinct hook_name (project shared by select/with_columns)
    assert "class JoinParams(TypedDict):" in hooks
    assert "class ProjectParams(TypedDict):" in hooks
    assert "class AggParams(TypedDict):" in hooks
    # join params carry the real keys
    for field_name in ("on:", "how: str", "left_on:", "right_on:", "suffix: str"):
        assert field_name in hooks
    # the four phase-hook aliases + the compute interceptor + FrameView
    for symbol in ("BeforeHook", "DuringHook", "AfterHook", "StateHook"):
        assert symbol in hooks
    assert "def compute(" in hooks
    assert "class FrameView:" in hooks


def test_hooks_module_types_the_params_of_engine_frame_ops(main_root):
    perform(_report(), ROOT, str(main_root))
    hooks = (main_root / "pkg" / "wrap" / "_core" / "hooks.py").read_text()
    assert "class UdfParams(TypedDict):" in hooks
    assert "inputs: tuple" in hooks
    assert "outputs: dict" in hooks


def test_multiple_classes_in_one_module(main_root):
    # a module may hold several wrapper classes (e.g. when/then builders)
    report = Report(
        polars_version="1.41.0",
        root_module=ROOT,
        symbols=[
            Symbol(
                "When.then",
                "polars.expr.whenthen.When.then",
                f"{ROOT}.whenthen",
                "When",
                "(self, x)",
                "Then",
                False,
            ),
            Symbol(
                "Then.otherwise",
                "polars.expr.whenthen.Then.otherwise",
                f"{ROOT}.whenthen",
                "Then",
                "(self, x)",
                "Expr",
                False,
            ),
        ],
    )
    perform(report, ROOT, str(main_root))
    text = (main_root / "pkg" / "wrap" / "whenthen.py").read_text()
    assert "class When(BaseWrapper):" in text
    assert "@register(_PlWhen)" in text and "@register(_PlThen)" in text


def _function(name: str, signature: str = "() -> 'Expr'") -> Symbol:
    return Symbol(
        f"functions.{name}",
        f"polars.functions.{name}",
        f"{ROOT}.functions",
        None,
        signature,
        "Expr",
        False,
    )


def test_functions_that_take_columns_read_patterns_as_col_does(main_root):
    report = _report()
    report.symbols += [_function("struct"), _function("any_horizontal")]
    perform(report, ROOT, str(main_root))
    funcs = (main_root / "pkg" / "wrap" / "functions.py").read_text()
    assert f"from {ROOT}._engine.column.scope import user_inputs" in funcs
    assert "return wrap(pl.struct(*u_args, **u_kwargs, eager=False))" in funcs
    assert "return wrap(pl.any_horizontal(*u_args, **u_kwargs))" in funcs
    stub = (main_root / "pkg" / "wrap" / "functions.pyi").read_text()
    assert "eager" not in stub


def test_all_leaves_out_the_internal_columns_and_has_no_delegation_test(tmp_path):
    code = tmp_path / "code" / "src" / "main" / "python"
    tests = tmp_path / "tests" / "src" / "utest" / "python"
    report = _report()
    report.symbols += [_function("all"), _function("element")]
    perform(report, ROOT, str(code), test_root=str(tests))
    funcs = (code / "pkg" / "wrap" / "functions.py").read_text()
    assert "def all(*names, ignore_nulls=True):" in funcs
    assert "hide_internal_columns(pl.col(*u_names), u_names)" in funcs
    text = (tests / "test_functions.py").read_text()
    assert "def test_all_runs():" in text
    assert "def test_all_delegates" not in text
    assert "def test_element_delegates" in text


def test_methods_that_take_columns_read_patterns_as_user_columns(main_root):
    report = _report()
    report.symbols.append(
        Symbol(
            "Expr.over",
            "polars.expr.expr.Expr.over",
            f"{ROOT}.expr",
            "Expr",
            "(self, partition_by: 'IntoExpr') -> 'Expr'",
            "Expr",
            False,
        )
    )
    perform(report, ROOT, str(main_root))
    expr = (main_root / "pkg" / "wrap" / "expr.py").read_text()
    assert f"from {ROOT}._engine.column.scope import user_inputs" in expr
    assert "return wrap(self._inner.over(*u_args, **u_kwargs))" in expr


def _namespace_method(namespace: str, leaf: str, name: str) -> Symbol:
    return Symbol(
        f"{namespace}.{name}",
        f"polars.expr.{leaf}.{namespace}.{name}",
        f"{ROOT}.{leaf}",
        namespace,
        "(self) -> 'Expr'",
        "Expr",
        False,
    )


def test_the_package_module_reaches_a_shadowed_builtin_through_builtins(main_root):
    report = _report()
    report.symbols += [
        Symbol(
            "LazyFrame.unique",
            "polars.lazyframe.frame.LazyFrame.unique",
            ROOT,
            "TableFrame",
            "(self, subset=None)",
            "LazyFrame",
            False,
        ),
        _namespace_method("ExprListNameSpace", "list", "len"),
    ]
    perform(report, ROOT, str(main_root))
    text = (main_root / "pkg" / "wrap" / "__init__.py").read_text()
    assert '"list")' in text
    assert "isinstance(u_subset, (builtins.list, tuple))" in text


def test_a_package_module_that_reads_a_shadowed_builtin_is_rejected():
    with pytest.raises(ValueError, match="built-ins \\['list'\\]"):
        generate._check_shadowed_builtins("items = list(range(3))\n", ["list", "expr"])
    generate._check_shadowed_builtins("items = builtins.list(range(3))\n", ["list"])


def test_our_own_functions_are_generated_beside_the_polars_ones(tmp_path):
    code = tmp_path / "code" / "src" / "main" / "python"
    tests = tmp_path / "tests" / "src" / "utest" / "python"
    perform(_report(), ROOT, str(code), test_root=str(tests))
    funcs = (code / "pkg" / "wrap" / "functions.py").read_text()
    assert "def sha256(expr):" in funcs
    assert f"from {ROOT}._engine.column.digest import sha256 as digest" in funcs
    stub = (code / "pkg" / "wrap" / "functions.pyi").read_text()
    assert "def sha256(expr: IntoExprColumn) -> Expr:" in stub
    text = (tests / "test_functions.py").read_text()
    assert "def test_sha256_runs():" in text
    assert "def test_sha256_delegates" not in text


def test_our_own_functions_need_the_functions_module(main_root):
    report = _report()
    report.symbols = [s for s in report.symbols if not s.id.startswith("functions.")]
    result = perform(report, ROOT, str(main_root))
    assert f"{ROOT}.functions" not in result.modules
    assert not (main_root / "pkg" / "wrap" / "functions.py").exists()


def test_a_then_is_an_expression(main_root):
    report = _report()
    report.symbols += [
        Symbol(
            f"{name}.otherwise",
            f"polars.expr.whenthen.{name}.otherwise",
            f"{ROOT}.whenthen",
            name,
            "(self, statement: 'IntoExpr') -> 'Expr'",
            "Expr",
            False,
        )
        for name in ("Then", "ChainedThen")
    ]
    perform(report, ROOT, str(main_root))
    text = (main_root / "pkg" / "wrap" / "whenthen.py").read_text()
    assert f"from {ROOT}.expr import Expr" in text
    assert "class Then(Expr):" in text
    assert "class ChainedThen(Expr):" in text
    stub = (main_root / "pkg" / "wrap" / "whenthen.pyi").read_text()
    assert f"from {ROOT}.expr import Expr" in stub
    assert "class Then(Expr):" in stub
    assert "class ChainedThen(Expr):" in stub


def test_operator_dunder_generated(main_root):
    perform(_report(), ROOT, str(main_root))
    expr = (main_root / "pkg" / "wrap" / "expr.py").read_text()
    assert "def __mul__(self, *args, **kwargs):" in expr
    assert "return wrap(self._inner.__mul__(*unwrap(args), **unwrap(kwargs)))" in expr


def test_init_defers_registry_load_off_the_import_path(main_root):
    perform(_report(), ROOT, str(main_root))
    init = (main_root / "pkg" / "wrap" / "__init__.py").read_text()
    # the submodule-import loop lives inside _load_registry (lazy), registered as a
    # loader — NOT run at import, so `import pkg.wrap` stays free of polars.
    assert "def _load_registry() -> None:" in init
    assert 'importlib.import_module(f"{__name__}.{submodule}")' in init
    assert "register_loader(_load_registry)" in init
    # the edition feature seam is installed lazily (guards/lineage/provenance),
    # not a hardcoded hook-module import
    assert (
        "from tabsdatak.extensions.tableframe._engine.features import install" in init
    )
    assert "install(TableFrame)" in init
    assert (
        '"expr"' in init and '"group_by"' in init
    )  # submodules registered for side-effects
    # no module-level polars import / eager loop on the import path
    assert "\nimport polars" not in init
    assert "\nfor _submodule" not in init
    # LazyGroupBy is imported locally inside group_by(), not re-exported at module top
    assert "        from pkg.wrap.group_by import LazyGroupBy" in init
    assert "\nfrom pkg.wrap.group_by import LazyGroupBy" not in init


def test_copyright_header_on_generated_files(main_root):
    perform(_report(), ROOT, str(main_root))
    for name in ("__init__.py", "expr.py", "functions.py", "expr.pyi"):
        first = (main_root / "pkg" / "wrap" / name).read_text().splitlines()[0]
        assert first.startswith("# Copyright ") and first.endswith("Tabsdata Inc.")


def test_generate_tests_into_test_root(tmp_path):
    code = tmp_path / "code" / "src" / "main" / "python"
    tests = tmp_path / "tests" / "src" / "utest" / "python"
    result = perform(_report(), ROOT, str(code), test_root=str(tests))
    names = {p.name for p in tests.glob("*.py")}
    assert {"test_expr.py", "test_functions.py", "test_group_by.py"} <= names
    assert "test_pkg.py" in names  # root module -> test_<first segment of root module>
    assert set(result.tests) >= {"test_expr", "test_functions", "test_pkg"}
    expr_test = (tests / "test_expr.py").read_text(encoding="utf-8")
    assert expr_test.splitlines()[0].startswith("# Copyright ")
    assert "def test_alias_delegates():" in expr_test
    assert (
        'getattr(inner, "alias").assert_called()' in expr_test
    )  # spies the polars call
    assert 'Expr._wrap(pl.col("a")).alias("z")' in expr_test
    assert "_evaluate(result, pl.LazyFrame(" in expr_test
    assert "pytest.skip" not in expr_test


def test_generate_tests_replaces_stale_generated_files_only(tmp_path):
    code = tmp_path / "code" / "src" / "main" / "python"
    tests = tmp_path / "tests" / "src" / "utest" / "python"
    perform(_report(), ROOT, str(code), test_root=str(tests))
    stale = tests / "expr.py"
    stale.write_text(
        (tests / "test_expr.py").read_text(encoding="utf-8"), encoding="utf-8"
    )
    custom = tests / "test_custom.py"
    custom.write_text("def test_mine():\n    pass\n", encoding="utf-8")
    perform(_report(), ROOT, str(code), test_root=str(tests))
    assert not stale.exists()
    assert custom.exists()
    assert (tests / "test_expr.py").exists()


def _regenerate_with_handwritten_stub(main_root, engine_frame: str) -> str:
    perform(_report(), ROOT, str(main_root))
    base = main_root / "pkg" / "wrap"
    engine = base / "_engine" / "frame" / "frame.py"
    engine.parent.mkdir(parents=True)
    engine.write_text(engine_frame)
    stub = base / "__init__.pyi"
    text = stub.read_text().replace(
        "class TableFrame(EngineFrame):",
        "# devguide-ref: frames\nclass TableFrame(EngineFrame):",
    )
    text = text.replace('"""', '"""Module doc.', 1)
    text += (
        "\n    # MANUAL CHANGE POST GEN: declared by hand.\n"
        "    def grok(self, schema: ColumnDefinition) -> TableFrame:\n"
        '        """Grok doc."""\n'
        "\n    def gone(self) -> TableFrame:\n"
        '        """Not on the engine frame."""\n'
    )
    text = text.replace(
        "from __future__ import annotations\n",
        "from __future__ import annotations\n\nfrom pkg.grok import ColumnDefinition\n",
    )
    stub.write_text(text)
    perform(_report(), ROOT, str(main_root))
    return stub.read_text()


def test_regeneration_keeps_module_docstring_first(main_root):
    text = _regenerate_with_handwritten_stub(main_root, "class EngineFrame: ...\n")
    assert ast.get_docstring(ast.parse(text)) == "Module doc."


def test_regeneration_keeps_comments(main_root):
    text = _regenerate_with_handwritten_stub(main_root, "class EngineFrame: ...\n")
    assert "# devguide-ref: frames\nclass TableFrame(EngineFrame):" in text


def test_regeneration_carries_engine_frame_members_with_imports(main_root):
    text = _regenerate_with_handwritten_stub(
        main_root, "class EngineFrame:\n    def grok(self, schema): ...\n"
    )
    assert "# MANUAL CHANGE POST GEN: declared by hand." in text
    assert "def grok(self, schema: ColumnDefinition) -> TableFrame:" in text
    assert "from pkg.grok import ColumnDefinition" in text
    assert "def gone(" not in text


def test_stub_imports_are_sorted(main_root):
    _regenerate_with_handwritten_stub(main_root, "class EngineFrame: ...\n")
    stubs = sorted(str(path) for path in (main_root / "pkg" / "wrap").glob("*.pyi"))
    config = str(Path(generate.__file__).parent / "ruff.toml")
    result = subprocess.run(
        [sys.executable, "-m", "ruff", "check", "--select", "I"]
        + ["--config", config, *stubs],
        capture_output=True,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stdout


def test_multiline_docstring_summary_stays_on_the_opening_line(main_root):
    perform(_report(), ROOT, str(main_root))
    stub = main_root / "pkg" / "wrap" / "expr.pyi"
    stub.write_text(
        stub.read_text().replace('""" """', '"""Summary.\n\n    Body.\n    """', 1)
    )
    perform(_report(), ROOT, str(main_root))
    assert '"""Summary.\n' in stub.read_text()
