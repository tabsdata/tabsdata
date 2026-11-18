#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import dataclasses
import types
import typing
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional, Sequence

import polars as pl
import pytest

# noinspection PyProtectedMember
from tabsdatak import _api
from tabsdatak._api import (
    LegacyDestTablesWarning,
    LegacySrcTablesWarning,
    LegacyStageFilesWarning,
    LegacyStreamStageWarning,
    warn_legacy_dest,
    warn_legacy_src,
    warn_legacy_stage,
)
from tabsdatak._handoff import DestinationContract, SourceContract, StageContract
from tabsdatak.api import (
    BasicDictSpec,
    BatchThresholds,
    Dest,
    FlowCtx,
    FunctionCtx,
    Src,
    StreamSrc,
    StreamThresholds,
    TransactionCtx,
)
from tabsdatak.error import ApiErrorCode, ApiException
from tabsdatak.spi import (
    ColumnsRule,
    Conn,
    CsvParseOptions,
    DestContext,
    DestDef,
    DestPlugin,
    DropColumnsRule,
    Explorer,
    FilesSpec,
    FrameMetadata,
    Layout,
    LazyFrameInput,
    NdjsonParseOptions,
    PluginCtx,
    PrefixColumnsRule,
    SourceFormat,
    SrcDef,
    SrcPlugin,
    SrcPluginCtx,
    SrcTablesSpec,
    StageFileStats,
    StreamSrcDef,
    StreamSrcPlugin,
    StreamSrcPluginCtx,
    StreamStageSrc,
    StreamStageSrcPlugin,
    StreamStateSpec,
    SystemColumnsInception,
    TableFileInput,
    TableFileSpec,
    TableMode,
    check_plugin_param_type,
    to_lazy_frame_inputs,
)


# A concrete Conn subclass we use throughout this module for binding.
@_api.dataclass(ApiErrorCode.API_14)
class _Conn(Conn):
    pass


@_api.dataclass(ApiErrorCode.API_14)
class _OtherConn(Conn):
    pass


# ---------------------------------------------------------------------------
# Src / StreamSrc / Dest no longer carry a ``conn`` field: ``conn`` is passed
# to the decorators (``@publisher`` ...) and to the plugin entry methods
# (``read_in`` / ``run`` / ``write_out``). The concrete config classes are
# plain abstract subclasses with their own per-source knobs.
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _CheckSrc(Src):
    pass


@_api.dataclass(ApiErrorCode.API_14)
class _CheckOtherSrc(Src):
    pass


class _GoodSrcPlugin(SrcPlugin[_Conn, _CheckSrc]):
    def read_in(
        self, ctx: SrcPluginCtx, conn: _Conn, src: _CheckSrc
    ) -> list[list[TableFileInput]]:
        return [[]]


class _PluginNoAnnotation(SrcPlugin[_Conn, _CheckSrc]):
    def read_in(self, ctx, conn, src):  # type: ignore[no-untyped-def]
        return [[]]


class _PluginWrongSrcType(SrcPlugin[_Conn, _CheckSrc]):
    def read_in(
        self, ctx: SrcPluginCtx, conn: _Conn, src: _CheckOtherSrc
    ) -> list[list[TableFileInput]]:
        return [[]]


class _PluginWrongConnType(SrcPlugin[_Conn, _CheckSrc]):
    def read_in(
        self, ctx: SrcPluginCtx, conn: _OtherConn, src: _CheckSrc
    ) -> list[list[TableFileInput]]:
        return [[]]


def testcheck_plugin_param_type_accepts_concrete_match():
    check_plugin_param_type(_GoodSrcPlugin, "read_in", "src", _CheckSrc)  # no raise
    check_plugin_param_type(_GoodSrcPlugin, "read_in", "conn", _Conn)  # no raise


def testcheck_plugin_param_type_accepts_subclass_of_declared():
    # If the plugin's parameter is annotated with a base class, the
    # binding's concrete subclass is still accepted.
    @_api.dataclass(ApiErrorCode.API_14)
    class _SubSrc(_CheckSrc):
        pass

    check_plugin_param_type(_GoodSrcPlugin, "read_in", "src", _SubSrc)


def testcheck_plugin_param_type_skips_when_no_annotation():
    # No annotation on the parameter -> skip silently.
    check_plugin_param_type(_PluginNoAnnotation, "read_in", "src", _CheckSrc)
    check_plugin_param_type(_PluginNoAnnotation, "read_in", "conn", _Conn)


def testcheck_plugin_param_type_rejects_incompatible_src_annotation():
    with pytest.raises(ValueError, match="`src` parameter is typed as"):
        check_plugin_param_type(_PluginWrongSrcType, "read_in", "src", _CheckSrc)


def testcheck_plugin_param_type_rejects_incompatible_conn_annotation():
    with pytest.raises(ValueError, match="`conn` parameter is typed as"):
        check_plugin_param_type(_PluginWrongConnType, "read_in", "conn", _Conn)


def testcheck_plugin_param_type_missing_method_raises():
    class _NoMethod:
        pass

    with pytest.raises(ValueError, match="missing required `read_in`"):
        check_plugin_param_type(_NoMethod, "read_in", "src", _CheckSrc)


def testcheck_plugin_param_type_skips_when_param_unbound_typevar():
    # An abstract plugin without an override surfaces the parameter as
    # the bound TypeVar -- not a concrete class, so the check skips
    # rather than raising.
    class _NotOverridden(SrcPlugin):
        pass

    check_plugin_param_type(_NotOverridden, "read_in", "src", _CheckSrc)
    check_plugin_param_type(_NotOverridden, "read_in", "conn", _Conn)


# ---------------------------------------------------------------------------
# ``SrcDef`` / ``StreamSrcDef`` / ``DestDef`` validators
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _SDSrc(Src):
    pass


@_api.dataclass(ApiErrorCode.API_14)
class _SDStreamSrc(StreamSrc):
    pass


@_api.dataclass(ApiErrorCode.API_14)
class _SDDest(Dest):
    pass


class _SDSrcPlugin(SrcPlugin[_Conn, _SDSrc]):
    def read_in(
        self, ctx: SrcPluginCtx, conn: _Conn, src: _SDSrc
    ) -> list[list[TableFileInput]]:
        return [[]]


class _SDStreamSrcPlugin(StreamSrcPlugin[_Conn, _SDStreamSrc]):
    def run(
        self,
        ctx: StreamSrcPluginCtx,
        conn: _Conn,
        stream_src: _SDStreamSrc,
    ) -> None:
        return None


class _SDDestPlugin(DestPlugin[_Conn, _SDDest]):
    def write_out(
        self, ctx: DestContext, conn: _Conn, dest: _SDDest, tables: list[TableFileSpec]
    ) -> None:
        return None


class _SDExplorer(Explorer[_Conn]):
    def metadata(self, conn: _Conn) -> Any:
        return None

    def data(self, conn: _Conn, query: str) -> Any:
        return None


# --- successful construction ---------------------------------------


def test_src_def_constructs_with_valid_fields():
    SrcDef(
        conn=_Conn,
        type_="ok",
        system="Test",
        src_version="v1",
        src=_SDSrc,
        table_mode=TableMode.SINGLE,
        cardinality=lambda s: 1,
        plugin=_SDSrcPlugin,
        explorer=_SDExplorer,
        icon=None,
    )


def test_stream_src_def_constructs_with_valid_fields():
    StreamSrcDef(
        conn=_Conn,
        type_="ok",
        system="Test",
        src_version="v1",
        src=_SDStreamSrc,
        cardinality=lambda s: 1,
        plugin=_SDStreamSrcPlugin,
        publisher_src=StreamStageSrc,
        explorer=_SDExplorer,
        icon=None,
    )


def test_dest_def_constructs_with_valid_fields():
    DestDef(
        conn=_Conn,
        type_="ok",
        system="Test",
        dest_version="v1",
        dest=_SDDest,
        cardinality=lambda d: 1,
        plugin=_SDDestPlugin,
        explorer=_SDExplorer,
        icon=None,
    )


# --- plugin signature mismatch --------------------------------------


# Module-level so forward-ref resolution in ``get_type_hints`` finds
# them via the module's globals when ``from __future__ import
# annotations`` turns annotations into strings.
@_api.dataclass(ApiErrorCode.API_14)
class _OtherSrc(Src):
    pass


@_api.dataclass(ApiErrorCode.API_14)
class _OtherDest(Dest):
    pass


@_api.dataclass(ApiErrorCode.API_14)
class _OtherStreamSrc(StreamSrc):
    pass


class _MismatchSrcPlugin(SrcPlugin[_Conn, _SDSrc]):
    # Annotated against ``_OtherSrc``, but the Def binds ``_SDSrc``.
    def read_in(
        self, ctx: SrcPluginCtx, conn: _Conn, src: _OtherSrc
    ) -> list[list[TableFileInput]]:
        return [[]]


class _MismatchConnSrcPlugin(SrcPlugin[_Conn, _SDSrc]):
    # ``conn`` annotated against ``_OtherConn``, but the Def binds ``_Conn``.
    def read_in(
        self, ctx: SrcPluginCtx, conn: _OtherConn, src: _SDSrc
    ) -> list[list[TableFileInput]]:
        return [[]]


class _MismatchDestPlugin(DestPlugin[_Conn, _SDDest]):
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _OtherDest,
        tables: list[TableFileSpec],
    ) -> None:
        return None


class _MismatchStreamSrcPlugin(StreamSrcPlugin[_Conn, _SDStreamSrc]):
    def run(
        self, ctx: StreamSrcPluginCtx, conn: _Conn, stream_src: _OtherStreamSrc
    ) -> None:
        return None


def test_src_def_rejects_plugin_with_mismatched_src_param():
    with pytest.raises(ApiException) as excinfo:
        SrcDef(
            conn=_Conn,
            type_="bad",
            system="Test",
            src_version="v1",
            src=_SDSrc,
            table_mode=TableMode.SINGLE,
            cardinality=lambda s: 1,
            plugin=_MismatchSrcPlugin,
            explorer=None,
            icon=None,
        )
    assert excinfo.value.api_error is ApiErrorCode.API_14


def test_src_def_rejects_plugin_with_mismatched_conn_param():
    with pytest.raises(ApiException) as excinfo:
        SrcDef(
            conn=_Conn,
            type_="bad",
            system="Test",
            src_version="v1",
            src=_SDSrc,
            table_mode=TableMode.SINGLE,
            cardinality=lambda s: 1,
            plugin=_MismatchConnSrcPlugin,
            explorer=None,
            icon=None,
        )
    assert excinfo.value.api_error is ApiErrorCode.API_14


def test_stream_src_def_rejects_plugin_with_mismatched_stream_src_param():
    with pytest.raises(ApiException) as excinfo:
        StreamSrcDef(
            conn=_Conn,
            type_="bad",
            system="Test",
            src_version="v1",
            src=_SDStreamSrc,
            cardinality=lambda s: 1,
            plugin=_MismatchStreamSrcPlugin,
            publisher_src=StreamStageSrc,
            explorer=None,
            icon=None,
        )
    assert excinfo.value.api_error is ApiErrorCode.API_15


def test_dest_def_rejects_plugin_with_mismatched_dest_param():
    with pytest.raises(ApiException) as excinfo:
        DestDef(
            conn=_Conn,
            type_="bad",
            system="Test",
            dest_version="v1",
            dest=_SDDest,
            cardinality=lambda d: 1,
            plugin=_MismatchDestPlugin,
            explorer=None,
            icon=None,
        )
    assert excinfo.value.api_error is ApiErrorCode.API_16


# --- explorer signature mismatch ------------------------------------


def test_src_def_rejects_explorer_with_mismatched_conn():
    class _BadExplorer(Explorer[_Conn]):
        def metadata(self, conn: _OtherConn) -> Any:
            return None

        def data(self, conn: _OtherConn, query: str) -> Any:
            return None

    with pytest.raises(ApiException) as excinfo:
        SrcDef(
            conn=_Conn,
            type_="bad",
            system="Test",
            src_version="v1",
            src=_SDSrc,
            table_mode=TableMode.SINGLE,
            cardinality=lambda s: 1,
            plugin=_SDSrcPlugin,
            explorer=_BadExplorer,
            icon=None,
        )
    assert excinfo.value.api_error is ApiErrorCode.API_14


def test_dest_def_rejects_explorer_with_mismatched_conn():
    class _BadExplorer(Explorer[_Conn]):
        def metadata(self, conn: _OtherConn) -> Any:
            return None

        def data(self, conn: _OtherConn, query: str) -> Any:
            return None

    with pytest.raises(ApiException) as excinfo:
        DestDef(
            conn=_Conn,
            type_="bad",
            system="Test",
            dest_version="v1",
            dest=_SDDest,
            cardinality=lambda d: 1,
            plugin=_SDDestPlugin,
            explorer=_BadExplorer,
            icon=None,
        )
    assert excinfo.value.api_error is ApiErrorCode.API_16


def test_src_def_explorer_none_skips_explorer_check():
    # explorer=None: the explorer check is skipped, even though the
    # plugin / src checks still run.
    SrcDef(
        conn=_Conn,
        type_="ok",
        system="Test",
        src_version="v1",
        src=_SDSrc,
        table_mode=TableMode.SINGLE,
        cardinality=lambda s: 1,
        plugin=_SDSrcPlugin,
        explorer=None,
        icon=None,
    )


def test_src_def_accepts_explorer_with_loose_conn_annotation():
    # Explorer's conn annotation is ``Conn`` (base) -- a binding's
    # concrete subclass is still assignable, so the check passes.
    class _LooseExplorer(Explorer[_Conn]):
        def metadata(self, conn: Conn) -> Any:
            return None

        def data(self, conn: Conn, query: str) -> Any:
            return None

    SrcDef(
        conn=_Conn,
        type_="ok",
        system="Test",
        src_version="v1",
        src=_SDSrc,
        table_mode=TableMode.SINGLE,
        cardinality=lambda s: 1,
        plugin=_SDSrcPlugin,
        explorer=_LooseExplorer,
        icon=None,
    )


# --- FunctionCtx (sibling of SrcPluginCtx / DestContext) ----------------


def test_function_ctx_is_abstract():
    """FunctionCtx is purely abstract -- cannot instantiate directly."""
    with pytest.raises(TypeError, match="abstract"):
        FunctionCtx()  # type: ignore[abstract]


def test_function_ctx_subclasses_trx_and_flow_ctx():
    """The role tag composes the two orthogonal abstract bases."""
    assert issubclass(FunctionCtx, TransactionCtx)
    assert issubclass(FunctionCtx, FlowCtx)


def test_function_ctx_is_not_a_plugin_ctx():
    """User functions are not plugins -- ``FunctionCtx`` deliberately
    excludes :class:`PluginCtx` so plugin-only surface (``work_dir``)
    doesn't leak into the user-function type contract."""
    assert not issubclass(FunctionCtx, PluginCtx)


def test_plugin_ctx_is_a_flow_ctx():
    """``PluginCtx`` carries the flow-level identifiers via
    :class:`FlowCtx`; user functions see only the identifiers."""
    assert issubclass(PluginCtx, FlowCtx)


def test_function_ctx_distinct_from_src_and_dest_ctx():
    """Three sibling role tags: separate identities so role-typed
    signatures stay honest."""
    assert FunctionCtx is not SrcPluginCtx
    assert FunctionCtx is not DestContext
    assert not issubclass(FunctionCtx, SrcPluginCtx)
    assert not issubclass(FunctionCtx, DestContext)
    assert not issubclass(SrcPluginCtx, FunctionCtx)
    assert not issubclass(DestContext, FunctionCtx)


def test_function_ctx_concrete_subclass_must_implement_abstracts():
    """A concrete subclass that doesn't implement every abstract member
    inherited from TransactionCtx + FlowCtx is itself abstract."""

    class _Half(FunctionCtx):
        # Only some abstracts implemented -- still abstract.
        @property
        def execution_id(self) -> str:
            return "x"

        @property
        def execution(self) -> str | None:
            return None

    with pytest.raises(TypeError, match="abstract"):
        _Half()  # type: ignore[abstract]


# --- FilesSpec ----------------------------------------------------------


def test_files_spec_rejects_empty_list():
    """:data:`FilesSpec` carries a ``min_length=1`` constraint: a slot
    that is present must hold at least one file."""
    from pydantic import BaseModel, ValidationError

    class _M(BaseModel):
        files: FilesSpec

    with pytest.raises(ValidationError):
        _M(files=[])


def test_files_spec_accepts_non_empty_list_of_paths():
    from pydantic import BaseModel

    class _M(BaseModel):
        files: FilesSpec

    model = _M(files=[Path("a.parquet"), Path("b.parquet")])
    assert model.files == [Path("a.parquet"), Path("b.parquet")]


# --- StreamSrcPluginCtx -------------------------------------------------


class _RecordingStreamCtx(StreamSrcPluginCtx):
    """Minimal concrete :class:`StreamSrcPluginCtx` that records what was
    staged and mimics the documented ``first_stage`` / ``stream_state``
    semantics, so the abstract contract has a reference implementation a
    signature drift would break."""

    def __init__(self) -> None:
        self.staged: list[tuple[list[list[Path]], StreamStateSpec]] = []
        self._stream_state: BasicDictSpec | None = None

    # PluginCtx surface (unused by these tests, stubbed).
    @property
    def work_dir(self) -> Path:
        return Path("/tmp")

    @property
    def project_id(self) -> str:
        return "test-project-id"

    @property
    def project(self) -> str:
        return "test-project"

    @property
    def collection_id(self) -> str:
        return "c-id"

    @property
    def collection(self) -> str:
        return "c"

    @property
    def function_id(self) -> str:
        return "f-id"

    @property
    def function(self) -> str:
        return "f"

    @property
    def function_version_id(self) -> str:
        return "test-function-version-id"

    # StreamSrcPluginCtx surface.
    @property
    def active(self) -> bool:
        return True

    @property
    def first_stage(self) -> bool:
        return not self.staged

    @property
    def stream_state(self) -> BasicDictSpec | None:
        return self._stream_state

    @property
    def thresholds(self) -> StreamThresholds:
        return StreamThresholds(batch=BatchThresholds(max_rows=1))

    def stage(
        self,
        tables_files: list[list[Path]],
        new_state: StreamStateSpec,
    ) -> None:
        self.staged.append((tables_files, new_state))
        # A dict is Tabsdata-owned state we persist; a plain callable means
        # the external system owns the offset, so Tabsdata keeps none and we
        # invoke the callable for its commit side effect.
        if isinstance(new_state, dict):
            self._stream_state = dict(new_state)
        else:
            self._stream_state = None
            new_state()

    def checkpoint(self, new_state: BasicDictSpec) -> None:
        self._stream_state = dict(new_state)

    def scan(self, file: StageFileStats) -> pl.LazyFrame:
        raise NotImplementedError("this context stages local files only")

    def unstage(self, files: Iterable[StageFileStats] | None = None) -> None:
        pass

    @property
    def pending(self) -> list[list[StageFileStats]]:
        return []


def test_stream_src_plugin_ctx_is_abstract():
    with pytest.raises(TypeError, match="abstract"):
        StreamSrcPluginCtx()  # type: ignore[abstract]


def test_stream_src_plugin_ctx_subclasses_plugin_ctx():
    assert issubclass(StreamSrcPluginCtx, PluginCtx)


def test_stream_src_plugin_ctx_partial_subclass_stays_abstract():
    """Implementing only some of the four stream abstracts (here just
    ``active``) leaves the subclass abstract."""

    class _Half(StreamSrcPluginCtx):
        @property
        def active(self) -> bool:
            return True

    with pytest.raises(TypeError, match="abstract"):
        _Half()  # type: ignore[abstract]


def test_first_stage_flips_after_first_stage_call():
    ctx = _RecordingStreamCtx()
    assert ctx.first_stage is True
    ctx.stage([[Path("a.parquet")]], {"cdc.offset": 1})
    assert ctx.first_stage is False


def test_a_checkpoint_replaces_the_state_without_staging():
    ctx = _RecordingStreamCtx()
    ctx.stage([[Path("a.parquet")]], {"cdc.offset": 1, "topic": "people"})
    ctx.checkpoint({"cdc.offset": 2, "topic": "people"})
    assert ctx.stream_state == {"cdc.offset": 2, "topic": "people"}
    assert len(ctx.staged) == 1


def test_stage_with_dict_state_exposes_stream_state():
    """A :data:`BasicDictSpec` commit makes its state readable on the
    next run via :attr:`stream_state`."""
    ctx = _RecordingStreamCtx()
    ctx.stage([[Path("a.parquet")]], {"cdc.offset": 9, "topic": "people"})
    assert ctx.stream_state == {"cdc.offset": 9, "topic": "people"}


def test_stage_with_plain_callable_keeps_stream_state_none():
    """When the external system owns the offset the plugin hands ``stage``
    a plain callable; ``stream_state`` stays ``None`` (and is *not* the
    'first run' signal -- ``first_stage`` is)."""
    ctx = _RecordingStreamCtx()
    committed = []
    ctx.stage([[Path("a.parquet")]], lambda: committed.append(True))
    assert ctx.stream_state is None
    assert ctx.first_stage is False
    assert committed == [True]


def test_stage_receives_positional_per_table_manifest():
    """``tables_files`` is positional by output-table index; an empty
    inner list means 'no files for that table this batch'."""
    ctx = _RecordingStreamCtx()
    manifest = [[Path("t0.parquet")], [], [Path("t2.parquet")]]
    ctx.stage(manifest, {})
    assert ctx.staged[0][0] == manifest


# --- destination handoff: list[pl.LazyFrame | None] -----------------------


class LegacyDestPlugin(DestPlugin[_Conn, _SDDest]):
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[TableFileSpec | None],
    ) -> None:
        return None


class UnannotatedDestPlugin(DestPlugin[_Conn, _SDDest]):
    def write_out(self, ctx, conn, dest, tables):  # type: ignore[no-untyped-def]
        return None


class LazyFrameDestPlugin(DestPlugin[_Conn, _SDDest, list[pl.LazyFrame | None]]):
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[pl.LazyFrame | None],
    ) -> None:
        return None


class InheritedDestPlugin(LazyFrameDestPlugin):
    pass


class OptionalFrameDestPlugin(
    DestPlugin[_Conn, _SDDest, list[Optional[pl.LazyFrame]]],
):
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[pl.LazyFrame | None],
    ) -> None:
        return None


class ExplicitLegacyDestPlugin(
    DestPlugin[_Conn, _SDDest, list[TableFileSpec | None]],
):
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[TableFileSpec | None],
    ) -> None:
        return None


class FramesWithoutNoneDestPlugin(DestPlugin[_Conn, _SDDest, list[pl.LazyFrame]]):  # type: ignore[type-var]
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[pl.LazyFrame],
    ) -> None:
        return None


class FilesWithoutNoneDestPlugin(DestPlugin[_Conn, _SDDest, list[TableFileSpec]]):  # type: ignore[type-var]
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[TableFileSpec],
    ) -> None:
        return None


class TablesWithoutNoneDestPlugin(
    DestPlugin[_Conn, _SDDest, list[pl.LazyFrame | None]],
):
    def write_out(  # type: ignore[override]
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[pl.LazyFrame],
    ) -> None:
        return None


class DataFrameDestPlugin(DestPlugin[_Conn, _SDDest, list[pl.DataFrame]]):  # type: ignore[type-var]
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[pl.DataFrame],
    ) -> None:
        return None


class BareFrameDestPlugin(DestPlugin[_Conn, _SDDest, pl.LazyFrame]):  # type: ignore[type-var]
    def write_out(
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: pl.LazyFrame,
    ) -> None:
        return None


class UndeclaredFramesDestPlugin(DestPlugin[_Conn, _SDDest]):
    def write_out(  # type: ignore[override]
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[pl.LazyFrame | None],
    ) -> None:
        return None


class OtherTablesDestPlugin(DestPlugin[_Conn, _SDDest, list[pl.LazyFrame | None]]):
    def write_out(  # type: ignore[override]
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: list[TableFileSpec],
    ) -> None:
        return None


class UnannotatedFramesDestPlugin(
    DestPlugin[_Conn, _SDDest, list[pl.LazyFrame | None]],
):
    def write_out(self, ctx, conn, dest, tables):  # type: ignore[no-untyped-def]
        return None


class UnresolvedFramesDestPlugin(
    DestPlugin[_Conn, _SDDest, list[pl.LazyFrame | None]],
):
    def write_out(self, ctx, conn, dest, tables: MissingFrames):  # type: ignore[name-defined]  # noqa: F821
        return None


class OtherTypeDestPlugin(DestPlugin[_Conn, _SDDest]):
    def write_out(  # type: ignore[override]
        self,
        ctx: DestContext,
        conn: _Conn,
        dest: _SDDest,
        tables: int,
    ) -> None:
        return None


def register(plugin: type[DestPlugin]) -> DestDef:
    return DestDef(
        conn=_Conn,
        type_="frames",
        system="Test",
        dest_version="v1",
        dest=_SDDest,
        cardinality=lambda d: 1,
        plugin=plugin,
        explorer=None,
        icon=None,
    )


@pytest.mark.parametrize(
    "plugin",
    [
        LegacyDestPlugin,
        UnannotatedDestPlugin,
        OtherTypeDestPlugin,
        ExplicitLegacyDestPlugin,
    ],
)
def test_a_plugin_without_frames_keeps_the_file_list(plugin):
    assert not DestinationContract(plugin).frames()
    register(plugin)


def test_a_plugin_overriding_nothing_keeps_the_file_list():
    class Abstract(DestPlugin):
        pass

    assert not DestinationContract(Abstract).frames()


@pytest.mark.parametrize(
    "plugin",
    [LazyFrameDestPlugin, InheritedDestPlugin, OptionalFrameDestPlugin],
)
def test_a_plugin_receives_the_lazy_frames_it_declares(plugin):
    assert DestinationContract(plugin).frames()
    register(plugin)


THIRD_TYPE = "declares list\\[pl.LazyFrame \\| None\\] as the third type"
ANNOTATE_FRAMES = "annotate it with list\\[pl.LazyFrame \\| None\\]"


@pytest.mark.parametrize(
    "plugin, message",
    [
        (DataFrameDestPlugin, THIRD_TYPE),
        (BareFrameDestPlugin, THIRD_TYPE),
        (FramesWithoutNoneDestPlugin, THIRD_TYPE),
        (FilesWithoutNoneDestPlugin, THIRD_TYPE),
        (UndeclaredFramesDestPlugin, "declares no frames"),
        (OtherTablesDestPlugin, ANNOTATE_FRAMES),
        (TablesWithoutNoneDestPlugin, ANNOTATE_FRAMES),
        (UnannotatedFramesDestPlugin, "annotate its fourth parameter"),
        (UnresolvedFramesDestPlugin, "does not resolve at runtime"),
    ],
)
def test_a_plugin_must_take_the_lazy_frames_it_declares(plugin, message):
    with pytest.raises(ValueError, match=message):
        DestinationContract(plugin).frames()
    with pytest.raises(ApiException) as raised:
        register(plugin)
    assert raised.value.api_error is ApiErrorCode.API_16


def test_an_unresolved_legacy_annotation_keeps_the_file_list():
    class Unresolved(DestPlugin):
        def write_out(self, ctx, conn, dest, tables: "MissingFiles"):  # noqa: F821
            return None

    assert not DestinationContract(Unresolved).frames()


def test_registering_a_legacy_plugin_warns_it_is_deprecated():
    with pytest.warns(LegacyDestTablesWarning, match="LegacyDestPlugin.write_out"):
        register(LegacyDestPlugin)


def test_registering_a_frames_plugin_warns_nothing(recwarn):
    register(LazyFrameDestPlugin)
    assert not [
        warning
        for warning in recwarn
        if issubclass(warning.category, LegacyDestTablesWarning)
    ]


def test_the_legacy_warning_names_the_replacement():
    with pytest.warns(LegacyDestTablesWarning) as raised:
        message = warn_legacy_dest(LegacyDestPlugin)
    assert "LegacyDestPlugin.write_out" in message
    assert "declare list[pl.LazyFrame | None]" in str(raised[0].message)


# --- source handoff: list[Iterable[LazyFrameInput]] -------------------------


class LazyFrameSrcPlugin(SrcPlugin[_Conn, _CheckSrc]):
    def read_in(
        self,
        ctx: SrcPluginCtx,
        conn: _Conn,
        src: _CheckSrc,
    ) -> list[Iterable[LazyFrameInput]]:
        return [[LazyFrameInput(pl.LazyFrame({"a": [1]}))]]


class InheritedSrcPlugin(LazyFrameSrcPlugin):
    pass


class SpecSrcPlugin(SrcPlugin[_Conn, _CheckSrc]):
    def read_in(
        self,
        ctx: SrcPluginCtx,
        conn: _Conn,
        src: _CheckSrc,
    ) -> SrcTablesSpec:
        return [[]]


def register_source(plugin: type[SrcPlugin]) -> SrcDef:
    return SrcDef(
        conn=_Conn,
        type_="frames",
        system="Test",
        src_version="v1",
        src=_CheckSrc,
        table_mode=TableMode.SINGLE,
        cardinality=lambda s: 1,
        plugin=plugin,
        explorer=None,
        icon=None,
    )


SCOPE = {
    "pl": pl,
    "Iterable": Iterable,
    "Iterator": Iterator,
    "Sequence": Sequence,
    "LazyFrameInput": LazyFrameInput,
    "TableFileInput": TableFileInput,
    "typing": typing,
}


def returning(annotation: str, scope: dict[str, Any]) -> type[SrcPlugin]:
    namespace: dict = {}
    exec(
        f"def read_in(self, context, connection, source) -> {annotation}: pass",
        scope,
        namespace,
    )
    return types.new_class(
        "ReturningPlugin",
        (SrcPlugin[_Conn, _CheckSrc],),
        exec_body=lambda body: body.update(namespace),
    )


@pytest.mark.parametrize(
    "plugin",
    [_GoodSrcPlugin, _PluginNoAnnotation, SpecSrcPlugin],
)
def test_a_source_plugin_without_frames_keeps_the_file_list(plugin):
    assert not SourceContract(plugin).frames()
    register_source(plugin)


def test_a_source_plugin_overriding_nothing_keeps_the_file_list():
    class Abstract(SrcPlugin):
        pass

    assert not SourceContract(Abstract).frames()


@pytest.mark.parametrize(
    "annotation",
    [
        "list[Iterable[LazyFrameInput]]",
        "list[typing.Iterable[LazyFrameInput]]",
    ],
)
def test_a_source_plugin_returning_frames_lands_them(annotation):
    plugin = returning(annotation, SCOPE)
    assert SourceContract(plugin).frames()
    register_source(plugin)


@pytest.mark.parametrize(
    "annotation",
    [
        "list[list[pl.LazyFrame]]",
        "list[Iterator[pl.LazyFrame]]",
    ],
)
def test_a_source_plugin_wraps_its_frames_in_lazy_frame_inputs(annotation):
    plugin = returning(annotation, SCOPE)
    with pytest.raises(ValueError, match="to_lazy_frame_inputs"):
        SourceContract(plugin).frames()
    with pytest.raises(ApiException) as raised:
        register_source(plugin)
    assert raised.value.api_error is ApiErrorCode.API_14


def test_a_source_plugin_inherits_the_frames_of_its_base():
    assert SourceContract(InheritedSrcPlugin).frames()


@pytest.mark.parametrize(
    "annotation",
    [
        "list[list[LazyFrameInput]]",
        "list[Iterator[LazyFrameInput]]",
        "Sequence[Iterable[LazyFrameInput]]",
        "list[Iterable[LazyFrameInput | TableFileInput]]",
    ],
)
def test_a_source_plugin_returns_exactly_iterables_of_inputs(annotation):
    plugin = returning(annotation, SCOPE)
    with pytest.raises(ValueError, match="-> list\\[Iterable\\[LazyFrameInput\\]\\]"):
        SourceContract(plugin).frames()
    with pytest.raises(ApiException) as raised:
        register_source(plugin)
    assert raised.value.api_error is ApiErrorCode.API_14


def test_a_frames_annotation_must_resolve_at_runtime():
    plugin = returning('"list[Iterable[LazyFrameInput]]"', {})
    with pytest.raises(ValueError, match="does not resolve at runtime"):
        SourceContract(plugin).frames()


def test_an_unresolved_legacy_annotation_keeps_the_source_file_list():
    assert not SourceContract(returning('"list[list[MissingInput]]"', {})).frames()


def test_a_lazy_frame_input_carries_nothing_by_default():
    frame = pl.LazyFrame({"a": ["1"]})
    table = LazyFrameInput(frame)
    assert (table.frame, table.metadata) == (frame, None)
    with pytest.raises(AttributeError):
        table.metadata = FrameMetadata()  # type: ignore[misc]


@pytest.mark.parametrize("source_format", list(SourceFormat))
def test_each_source_format_has_its_own_parse_options(source_format):
    options = source_format.parse_options_class
    assert options.__name__.lower().startswith(source_format.value)
    FrameMetadata(format=source_format, typed=False, parsing=options())


@pytest.mark.parametrize(
    "arguments, error, match",
    [
        ({"layout": Layout.SERIALIZED}, ValueError, "serialized frame"),
        ({"typed": False}, ValueError, "untyped frame"),
        ({"parsing": CsvParseOptions()}, ValueError, "Parse options"),
        (
            {"format": SourceFormat.CSV, "parsing": NdjsonParseOptions()},
            TypeError,
            "takes CsvParseOptions, not NdjsonParseOptions",
        ),
    ],
    ids=["serialized", "untyped", "parse options", "other format's options"],
)
def test_frame_metadata_is_refused_without_its_format(arguments, error, match):
    with pytest.raises(error, match=match):
        FrameMetadata(**arguments)


def test_frame_metadata_serves_with_no_columns_rules_creating_every_system_column():
    metadata = FrameMetadata()
    assert metadata.rules == ()
    assert metadata.inception is SystemColumnsInception.CREATE_ALL


def test_frame_metadata_keeps_its_columns_rules_in_order_as_a_tuple():
    rules = [
        DropColumnsRule(r"\$td\..*"),
        PrefixColumnsRule(r"@td\..*", "_remote_"),
        DropColumnsRule(r"_remote_@td\.origin\..*"),
    ]
    metadata = FrameMetadata(
        rules=rules, inception=SystemColumnsInception.CREATE_MISSING
    )
    assert metadata.rules == tuple(rules)
    assert metadata == FrameMetadata(
        rules=tuple(rules), inception=SystemColumnsInception.CREATE_MISSING
    )
    assert hash(metadata)


def test_frame_metadata_refuses_a_columns_rule_that_is_not_one():
    with pytest.raises(TypeError, match="ColumnsRule, not str"):
        FrameMetadata(rules=[r"\$td\..*"])


def test_a_bare_columns_rule_cannot_be_created():
    with pytest.raises(TypeError, match="abstract class ColumnsRule"):
        ColumnsRule(".*")


@pytest.mark.parametrize(
    "rule",
    [
        lambda: DropColumnsRule("(unclosed"),
        lambda: PrefixColumnsRule("(unclosed", "_p_"),
    ],
)
def test_a_columns_rule_with_an_invalid_pattern_is_refused(rule):
    with pytest.raises(ApiException) as excinfo:
        rule()
    assert excinfo.value.api_error is ApiErrorCode.API_31
    assert "API-32: not a valid regular expression" in str(excinfo.value)
    assert "'(unclosed'" in str(excinfo.value)


@pytest.mark.parametrize("prefix", ["", "p_", "$td._", "@td._", " _"])
def test_a_prefix_columns_rule_refuses_a_prefix_not_starting_with_an_underscore(
    prefix,
):
    with pytest.raises(ApiException) as excinfo:
        PrefixColumnsRule(".*", prefix)
    assert excinfo.value.api_error is ApiErrorCode.API_31
    assert "API-33: not a valid columns rule prefix" in str(excinfo.value)


@pytest.mark.parametrize("prefix", ["_", "_remote_", "__", "_$td.", "_\n"])
def test_a_prefix_columns_rule_takes_a_prefix_starting_with_an_underscore(prefix):
    assert PrefixColumnsRule(".*", prefix).prefix == prefix


def test_a_columns_rule_is_frozen():
    rule = DropColumnsRule(".*")
    with pytest.raises(dataclasses.FrozenInstanceError):
        rule.pattern = "x"


@pytest.mark.parametrize(
    "rule, name, renamed",
    [
        (DropColumnsRule(r"\$td\..*"), "$td.id", None),
        (DropColumnsRule(r"\$td\..*"), "id", "id"),
        (DropColumnsRule("td"), "$td.id", "$td.id"),
        (DropColumnsRule("no column has this name"), "$td.id", "$td.id"),
        (PrefixColumnsRule(r"@td\..*", "_remote_"), "@td.page", "_remote_@td.page"),
        (PrefixColumnsRule(r"@td\..*", "_remote_"), "page", "page"),
        (PrefixColumnsRule("page", "_r_"), "pages", "pages"),
    ],
)
def test_a_columns_rule_matches_the_whole_name(rule, name, renamed):
    # noinspection PyProtectedMember
    assert rule._rename(name) == renamed


def test_each_columns_rule_is_tagged_with_its_kind():
    assert DropColumnsRule(".*").rule == "drop"
    assert PrefixColumnsRule(".*", "_p_").rule == "prefix"
    assert PrefixColumnsRule(".*", "_p_") == PrefixColumnsRule(
        pattern=".*", prefix="_p_", rule="prefix"
    )


@pytest.mark.parametrize(
    "rule",
    [
        lambda: DropColumnsRule(".*", rule="prefix"),
        lambda: PrefixColumnsRule(".*", "_p_", rule="drop"),
    ],
)
def test_a_columns_rule_refuses_another_kinds_tag(rule):
    with pytest.raises(ApiException) as excinfo:
        rule()
    assert excinfo.value.api_error is ApiErrorCode.API_31


def test_bare_frames_wrap_as_lazy_frame_inputs():
    first, second = pl.LazyFrame({"a": [1]}), pl.LazyFrame({"a": [2]})
    assert to_lazy_frame_inputs([[first, second], []]) == [
        [LazyFrameInput(first), LazyFrameInput(second)],
        [],
    ]


def test_registering_a_legacy_source_plugin_warns_it_is_deprecated():
    with pytest.warns(LegacySrcTablesWarning, match="_GoodSrcPlugin.read_in"):
        register_source(_GoodSrcPlugin)


def test_registering_a_frames_source_plugin_warns_nothing(recwarn):
    register_source(LazyFrameSrcPlugin)
    assert not [
        warning
        for warning in recwarn
        if issubclass(warning.category, LegacySrcTablesWarning)
    ]


def test_a_stream_stage_source_plugin_is_not_deprecated():
    class Stage(StreamStageSrcPlugin):
        pass

    assert SourceContract(Stage).frames()
    assert not SourceContract(Stage).deprecated()
    assert SourceContract(_GoodSrcPlugin).deprecated()


class _FramesStage(StreamStageSrcPlugin):
    def process_files(
        self,
        ctx: SrcPluginCtx,
        files: list[Iterable[LazyFrameInput]],
    ) -> list[Iterable[LazyFrameInput]]:
        return [
            [LazyFrameInput(table.frame.select(pl.col("id") * 10)) for table in slot]
            for slot in files
        ]


class _FilesStage(StreamStageSrcPlugin):
    def process_files(
        self,
        ctx: SrcPluginCtx,
        files: list[list[TableFileInput]],
    ) -> list[list[TableFileInput]]:
        return [list(reversed(slot)) for slot in files]


class _UnannotatedStage(StreamStageSrcPlugin):
    def process_files(self, ctx, files):
        return files


class _StageCtx:
    def __init__(self, work_dir: Path) -> None:
        self.work_dir = work_dir


def _staged(*slots: list[int]) -> list[Iterable[LazyFrameInput]]:
    return [
        [LazyFrameInput(pl.LazyFrame({"id": [value]})) for value in slot]
        for slot in slots
    ]


def _ids(tables: list[Iterable[LazyFrameInput]]) -> list[list[int]]:
    return [
        [value for table in slot for value in table.frame.collect()["id"].to_list()]
        for slot in tables
    ]


@pytest.mark.parametrize(
    "plugin, frames",
    [
        (StreamStageSrcPlugin, True),
        (_FramesStage, True),
        (_FilesStage, False),
        (_UnannotatedStage, False),
    ],
    ids=["base", "frames", "files", "unannotated"],
)
def test_a_stage_hook_takes_frames_unless_it_declares_files(plugin, frames):
    assert StageContract(plugin).frames() is frames


def test_a_stage_hook_taking_bare_frames_is_refused():
    class Bare(StreamStageSrcPlugin):
        def process_files(self, ctx, files: list[list[pl.LazyFrame]]):
            return files

    with pytest.raises(ValueError, match="LazyFrameInput"):
        StageContract(Bare).frames()


def test_a_frames_stage_hook_works_on_the_staged_tables(tmp_path):
    tables = StageContract(_FramesStage).process(
        _FramesStage(), _StageCtx(tmp_path), _staged([1, 2], [3])
    )
    assert _ids(tables) == [[10, 20], [30]]
    assert list(tmp_path.iterdir()) == []


def test_a_files_stage_hook_works_on_local_copies_and_is_deprecated(tmp_path):
    with pytest.warns(LegacyStageFilesWarning, match="_FilesStage.process_files"):
        tables = StageContract(_FilesStage).process(
            _FilesStage(), _StageCtx(tmp_path), _staged([1, 2], [3])
        )
    assert _ids(tables) == [[2, 1], [3]]


def test_a_files_stage_hook_cannot_take_how_a_table_is_served(tmp_path):
    served = [
        [
            LazyFrameInput(
                pl.LazyFrame({"id": ["1"]}),
                metadata=lambda: FrameMetadata(pl.Schema({"id": pl.Int64})),
            )
        ]
    ]
    with pytest.warns(LegacyStageFilesWarning):
        with pytest.raises(TypeError, match="how table 0 of slot 0 is served"):
            StageContract(_FilesStage).process(
                _FilesStage(), _StageCtx(tmp_path), served
            )


def test_a_files_stage_hook_takes_the_metadata_columns(tmp_path):
    columns = [
        [
            LazyFrameInput(
                pl.LazyFrame({"id": [1]}),
                metadata=FrameMetadata(columns={"@page": 1}),
            )
        ]
    ]
    with pytest.warns(LegacyStageFilesWarning):
        [[table]] = StageContract(_FilesStage).process(
            _FilesStage(), _StageCtx(tmp_path), columns
        )
    assert table.metadata == FrameMetadata(columns={"@page": 1})


def test_a_stage_hook_returning_the_other_form_is_refused(tmp_path):
    class Mixed(StreamStageSrcPlugin):
        def process_files(
            self,
            ctx: SrcPluginCtx,
            files: list[Iterable[LazyFrameInput]],
        ) -> list[Iterable[LazyFrameInput]]:
            return [[TableFileInput(file=tmp_path / "x.parquet")]]

    with pytest.raises(TypeError, match="TableFileInput"):
        StageContract(Mixed).process(Mixed(), _StageCtx(tmp_path), _staged([1]))


def test_the_legacy_source_warning_names_the_replacement():
    with pytest.warns(LegacySrcTablesWarning) as raised:
        message = warn_legacy_src(_GoodSrcPlugin)
    assert "_GoodSrcPlugin.read_in" in message
    assert "return LazyFrameInputs" in str(raised[0].message)


def test_the_legacy_stage_warning_names_the_replacement():
    with pytest.warns(LegacyStreamStageWarning) as raised:
        message = warn_legacy_stage(_GoodSrcPlugin)
    assert "_GoodSrcPlugin stages" in message
    assert "LazyFrameInput" in str(raised[0].message)


def test_a_stream_context_without_scan_unstage_and_pending_stays_abstract():
    class Partial(_RecordingStreamCtx):
        scan = StreamSrcPluginCtx.scan
        unstage = StreamSrcPluginCtx.unstage
        pending = StreamSrcPluginCtx.pending

    with pytest.raises(TypeError, match="abstract"):
        Partial()  # type: ignore[abstract]
