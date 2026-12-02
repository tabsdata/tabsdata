#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import dataclasses as _stdlib_dc
import inspect
import sys
import textwrap
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import BaseModel, ConfigDict, ValidationError
from pydantic.dataclasses import dataclass as _pdc

# noinspection PyProtectedMember
from tabsdatak import _api, _connectors as _connectors, _info, api as m, spi, tableframe
from tabsdatak.api import (
    CollTableNameSpec,
    Secret,
    Src,
)
from tabsdatak.error import (
    DEBUG_FRAMES_ENV_VAR,
    ApiErrorCode,
    ApiException,
    ApiInitException,
    ConstraintError,
)


@pytest.fixture(autouse=True)
def _restore_sys_modules():
    """`_import_user_module` imports bundled user files under bare
    top-level names (``a``, ``helper``, ``supporter``, ...) and does not
    unregister them -- the runner uses a fresh process per function. In
    tests ``sys.modules`` is shared, so snapshot and restore it around
    every test to keep those names from leaking into unrelated tests on
    the same worker."""
    saved = dict(sys.modules)
    try:
        yield
    finally:
        for name in list(sys.modules):
            if name not in saved:
                del sys.modules[name]
        sys.modules.update(saved)


# ---------------------------------------------------------------------------
# 1. ``_api.dataclass`` frozen-by-default invariant + opt-out
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _FrozenByDefault(_api.JsonSerde):
    x: int


@_api.dataclass(ApiErrorCode.API_14, frozen=False)
class _MutableOptOut(_api.JsonSerde):
    x: int


def test_dataclass_is_frozen_by_default():
    obj = _FrozenByDefault(x=1)
    with pytest.raises((FrozenInstanceError, ValidationError, ApiException)):
        obj.x = 2  # type: ignore[misc]


def test_dataclass_frozen_false_opts_out():
    obj = _MutableOptOut(x=1)
    obj.x = 2  # type: ignore[misc]
    assert obj.x == 2


# ---------------------------------------------------------------------------
# 5. ``_api.dataclass`` error wrapping (ValidationError -> ApiException)
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _RequiresField(_api.JsonSerde):
    name: str


def test_dataclass_wraps_validation_error_with_registered_exception(monkeypatch):
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as excinfo:
        _RequiresField()  # type: ignore[call-arg]
    assert excinfo.value.api_error is ApiErrorCode.API_14
    # API_14 declares ApiInitException as its exception class.
    assert type(excinfo.value) is ApiInitException
    # Cause is preserved as the underlying pydantic ValidationError.
    assert isinstance(excinfo.value.cause, ValidationError)


def test_dataclass_does_not_wrap_construction_errors_unrelated_to_validation():
    # A non-ValidationError raised during ``__init__`` is propagated
    # untouched (the wrapper only catches pydantic's ValidationError).
    @_api.dataclass(ApiErrorCode.API_14)
    class _Boomer(_api.JsonSerde):
        x: int

        def __post_init__(self):
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        _Boomer(x=1)


# ---------------------------------------------------------------------------
# 5b. ``_api.validate_call`` error wrapping (ValidationError -> ApiException)
# ---------------------------------------------------------------------------


@_api.validate_call(ApiErrorCode.API_14)
def _doubled(n: int) -> int:
    return n * 2


def test_validate_call_passes_valid_arguments_through():
    assert _doubled(3) == 6
    # Pydantic coercion applies, exactly as it does on a dataclass field.
    assert _doubled("3") == 6  # type: ignore[arg-type]


def test_validate_call_wraps_validation_error_with_registered_exception(monkeypatch):
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as excinfo:
        _doubled("not-a-number")  # type: ignore[arg-type]
    assert excinfo.value.api_error is ApiErrorCode.API_14
    assert type(excinfo.value) is ApiInitException
    assert isinstance(excinfo.value.cause, ValidationError)


def test_validate_call_wraps_missing_argument():
    with pytest.raises(ApiException) as excinfo:
        _doubled()  # type: ignore[call-arg]
    assert excinfo.value.api_error is ApiErrorCode.API_14


def test_validate_call_does_not_wrap_errors_unrelated_to_validation():
    @_api.validate_call(ApiErrorCode.API_14)
    def _boomer(n: int) -> int:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        _boomer(1)


def test_validate_call_records_api_error_and_preserves_metadata():
    assert _doubled.__api_error__ is ApiErrorCode.API_14
    assert _doubled.__name__ == "_doubled"
    assert list(inspect.signature(_doubled).parameters) == ["n"]


class _Opaque:
    """A type pydantic cannot build a schema for without
    ``arbitrary_types_allowed``. Module level so the ``from __future__
    import annotations`` string annotation resolves."""


@_api.validate_call(
    ApiErrorCode.API_14, config=ConfigDict(arbitrary_types_allowed=True)
)
def _takes_opaque(value: _Opaque) -> _Opaque:
    return value


def test_validate_call_forwards_config_for_arbitrary_types():
    opaque = _Opaque()
    assert _takes_opaque(opaque) is opaque
    with pytest.raises(ApiException) as excinfo:
        _takes_opaque("nope")  # type: ignore[arg-type]
    assert excinfo.value.api_error is ApiErrorCode.API_14


def test_validate_call_forwards_validate_return():
    @_api.validate_call(ApiErrorCode.API_14, validate_return=True)
    def _lies() -> int:
        return "not-an-int"  # type: ignore[return-value]

    with pytest.raises(ApiException) as excinfo:
        _lies()
    assert excinfo.value.api_error is ApiErrorCode.API_14


@_api.validate_call(ApiErrorCode.API_14)
def _named(table: CollTableNameSpec, n: int) -> int:
    return n


def test_validate_call_names_positional_arguments_in_the_message(monkeypatch):
    # Passed positionally, pydantic locates the bad argument by index;
    # the message must name the parameter, as the dataclass path does.
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as excinfo:
        _named("bad name", 1)
    message = str(excinfo.value)
    assert "table: " in message
    assert "0: " not in message
    assert [e["loc"] for e in excinfo.value.cause.errors()] == [("table",)]


def test_validate_call_positional_and_keyword_messages_agree(monkeypatch):
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as positional:
        _named("bad name", 1)
    with pytest.raises(ApiException) as keyword:
        _named(table="bad name", n=1)
    assert str(positional.value) == str(keyword.value)


def test_validate_call_renders_constraint_error_code(monkeypatch):
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as excinfo:
        _named("bad name", 1)
    # `_render_cause` reads the ConstraintError back off the pydantic
    # error context, so the specific rule code survives the rebuild.
    assert str(ApiErrorCode.API_25) in str(excinfo.value)


def test_validate_call_keeps_surplus_positional_index(monkeypatch):
    # Index 2 binds to no parameter -- there is no name to report, so
    # the index must survive untouched.
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as excinfo:
        _named("t", 1, 3)  # type: ignore[call-arg]
    assert [e["loc"] for e in excinfo.value.cause.errors()] == [(2,)]


def test_validate_call_reports_every_bad_argument(monkeypatch):
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    with pytest.raises(ApiException) as excinfo:
        _named("bad name", "not-an-int")  # type: ignore[arg-type]
    assert [e["loc"] for e in excinfo.value.cause.errors()] == [("table",), ("n",)]


def test_validate_call_on_init_tags_construction():
    class _Point:
        @_api.validate_call(ApiErrorCode.API_14)
        def __init__(self, x: int) -> None:
            self.x = x

    assert _Point(1).x == 1
    with pytest.raises(ApiException) as excinfo:
        _Point("nope")  # type: ignore[arg-type]
    assert excinfo.value.api_error is ApiErrorCode.API_14


# ---------------------------------------------------------------------------
# 6. Polymorphic-field serialization: subclass at parent-typed slot
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _SrcWithRefField(Src):
    e: Secret


def test_secret_hydrated_at_field_dumps_dehydrated():
    # ``e: Secret`` populated with a value. A ``Secret`` always serializes
    # to the dehydrated ``":secret:"`` marker -- not an envelope, and never
    # its value -- even when it sits inside a polymorphic ``Src`` envelope.
    s = _SrcWithRefField(e=Secret("my-literal"))
    d = s.to_dict()
    assert d["spec"]["e"] == ":secret:"


def test_secret_dehydrated_at_field_dumps_dehydrated():
    # A dehydrated ``Secret()`` also dumps to the ``":secret:"`` marker.
    s = _SrcWithRefField(e=Secret())
    assert s.to_dict()["spec"]["e"] == ":secret:"


# ---------------------------------------------------------------------------
# 7. ``_JsonSerde`` instance pass-through
# ---------------------------------------------------------------------------


def test_already_instance_at_parent_slot_passes_through_unchanged():
    # Passing a pre-built Secret instance as the value to a field must not
    # rebuild it -- the validator returns the existing instance.
    inner = Secret("HOME")
    s = _SrcWithRefField(e=inner)
    assert s.e is inner


def test_already_instance_via_pydantic_validator(monkeypatch):
    # The same identity is preserved when the instance flows through
    # pydantic dispatch (not just direct construction).
    monkeypatch.setenv(DEBUG_FRAMES_ENV_VAR, "0")
    inner = Secret()

    # Round-trip: building a Src that holds the secret, then accessing
    # ``.e`` on a nested Secret-typed field is the standard path; here we
    # just confirm the instance path through the schema's wrap-validator.
    @_api.dataclass(ApiErrorCode.API_14)
    class _SrcWithSecretField(Src):
        s: Secret

    src = _SrcWithSecretField(s=inner)
    assert src.s is inner


# ===========================================================================
# _api.JsonSerde / Info round-trips (was test_serde.py)
# ===========================================================================


class _SerdeSrcPlugin(spi.SrcPlugin): ...


class _SerdeDestPlugin(spi.DestPlugin): ...


@_api.dataclass(ApiErrorCode.API_14)
class _SerdeSrc(m.Src):
    name: str = "default"


_connectors.register_src(
    spi.SrcDef(
        conn=spi.Conn,
        type_="serde_test_src",
        system="Test",
        src_version="v1",
        src=_SerdeSrc,
        table_mode=spi.TableMode.SINGLE,
        cardinality=lambda src: 1,
        plugin=_SerdeSrcPlugin,
        explorer=None,
        icon=None,
    )
)


@_api.dataclass(ApiErrorCode.API_14)
class _SerdeDest(m.Dest):
    name: str = "default"


_connectors.register_dest(
    spi.DestDef(
        conn=spi.Conn,
        type_="serde_test_dest",
        system="Test",
        dest_version="v1",
        dest=_SerdeDest,
        cardinality=lambda dest: 1,
        plugin=_SerdeDestPlugin,
        explorer=None,
        icon=None,
    )
)


def serde_pub_func(t1: tableframe.TableFrame | None) -> tableframe.TableFrame | None:
    return t1


def serde_sub_func(t1: tableframe.TableFrame | None) -> tableframe.TableFrame | None:
    return t1


def serde_xform_func(t1: tableframe.TableFrame | None) -> tableframe.TableFrame | None:
    return t1


# Migration-chain fixtures must be at module top level so the type
# string ("module:qualname") resolves on load.


@_api.dataclass(ApiErrorCode.API_14)
class _MigratingSrc(m.Src):
    a: int
    b: int = 0
    c: int = 0


_MigratingSrc.__api_version__ = "1.2"
_MigratingSrc.__migrations__ = {
    "1.0": ("1.1", lambda s: {**s, "b": 10}),
    "1.1": ("1.2", lambda s: {**s, "c": 100}),
}


@_api.dataclass(ApiErrorCode.API_14)
class _MissingStepSrc(m.Src):
    a: int


_MissingStepSrc.__api_version__ = "2.0"
# No migration registered for "1.0" -> "2.0".


# ---------------------------------------------------------------------------
# Multi-style fixtures: a Conn subclass written each of the three ways.
# All must round-trip identically through _api.JsonSerde.
# ---------------------------------------------------------------------------


@_stdlib_dc.dataclass
class _StdlibConn(spi.Conn):
    host: str
    port: int = 5432


@_pdc
class _PdcConn(spi.Conn):
    host: str
    port: int = 5432


class _BmConn(spi.Conn, BaseModel):
    host: str
    port: int = 5432


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _build_publisher() -> _info.PublisherInfo:
    @m.publisher(
        source=_SerdeSrc(name="src1"),
        output_tables=["out"],
    )
    def p(t1: tableframe.TableFrame | None) -> tableframe.TableFrame | None:
        return t1

    # Replace the local closure with a module-level function so the
    # serialization round-trip can resolve it. Decorators don't compose
    # neatly with module-level functions in test files, so we mutate
    # `func` post-hoc rather than re-architect the fixture.
    object.__setattr__(p, "func", serde_pub_func)
    return p


# ---------------------------------------------------------------------------
# _api.qualified_class / _api.resolve_class
# ---------------------------------------------------------------------------


def test_qualified_class_round_trips():
    s = _api.qualified_class(_SerdeSrc)
    assert _api.resolve_class(s) is _SerdeSrc


def test_qualified_class_rejects_local_class():
    class Local:
        pass

    with pytest.raises(ValueError, match="locally-defined"):
        _api.qualified_class(Local)


def test_resolve_class_rejects_bad_format():
    with pytest.raises(ValueError, match="expected"):
        _api.resolve_class("no_colon_here")


def test_resolve_class_rejects_unknown_module():
    with pytest.raises(ValueError, match="could not be imported"):
        _api.resolve_class("not_a_real_module_xyz:Foo")


def test_resolve_class_rejects_unknown_attribute():
    with pytest.raises(ValueError, match="attribute path not found"):
        _api.resolve_class("tabsdatak.api:DoesNotExist")


def test_resolve_class_rejects_non_class():
    with pytest.raises(ValueError, match="did not resolve to a class"):
        # `tabsdatak.api.publisher` is a function, not a class.
        _api.resolve_class("tabsdatak.api:publisher")


# ---------------------------------------------------------------------------
# _api.callable_to_str / _api.callable_from_str
# ---------------------------------------------------------------------------


def test_callable_round_trips():
    s = _api.callable_to_str(serde_pub_func)
    assert _api.callable_from_str(s) is serde_pub_func


def test_callable_to_str_rejects_closure():
    def local_fn():
        pass

    with pytest.raises(ValueError, match="locally-defined"):
        _api.callable_to_str(local_fn)


# ---------------------------------------------------------------------------
# _api._import_user_module: bundled-user-code import with relative imports
#
# The runner records ``func`` bare (``"publisher:publish"``) and puts the
# bundle's flat ``user_code/`` folder on ``sys.path``. A plain top-level
# import of ``publisher`` gives it no parent package, so a
# ``from .sibling import ...`` inside it fails. The resolver retries such
# a bare module as a submodule of a synthetic package rooted at the
# folder so the relative import resolves -- while installed packages and
# dotted names keep importing plainly.
# ---------------------------------------------------------------------------


def test_callable_from_str_resolves_relative_sibling_import(tmp_path, monkeypatch):
    (tmp_path / "supporter.py").write_text(
        "def support():\n    return 'SUPPORT-OK'\n", encoding="utf-8"
    )
    (tmp_path / "publisher.py").write_text(
        "from .supporter import support\n\ndef publish():\n    return support()\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    fn = _api.callable_from_str("publisher:publish")
    assert fn() == "SUPPORT-OK"


def test_callable_from_str_resolves_absolute_sibling_import(tmp_path, monkeypatch):
    (tmp_path / "supporter.py").write_text(
        "def support():\n    return 'ABS-OK'\n", encoding="utf-8"
    )
    (tmp_path / "publisher_abs.py").write_text(
        "from supporter import support\n\ndef publish():\n    return support()\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    fn = _api.callable_from_str("publisher_abs:publish")
    assert fn() == "ABS-OK"


def test_resolve_class_resolves_relative_sibling_import(tmp_path, monkeypatch):
    (tmp_path / "base.py").write_text("TAG = 'BASE'\n", encoding="utf-8")
    (tmp_path / "srcmod.py").write_text(
        "from .base import TAG\n\nclass MySrc:\n    tag = TAG\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    cls = _api.resolve_class("srcmod:MySrc")
    assert cls.tag == "BASE"


def test_import_user_module_leaves_installed_package_untouched(tmp_path, monkeypatch):
    # A folder on sys.path with an unrelated file must not divert a plain
    # ``import json`` to a synthetic package.
    (tmp_path / "unrelated.py").write_text("x = 1\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))

    import json as stdlib_json

    assert _api._import_user_module("json") is stdlib_json


def test_import_user_module_dotted_name_imports_plainly(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(tmp_path))
    import collections.abc as collections_abc

    assert _api._import_user_module("collections.abc") is collections_abc


def test_import_user_module_prefers_user_code_file_over_installed(
    tmp_path, monkeypatch
):
    """A user file named after an installed package (``json.py``) sitting in
    a bundle ``user_code/`` folder is preferred over the installed package,
    so its recorded ``func`` resolves. Register records such a file bare
    (its synthetic prefix protects it there); the runtime must resolve it
    to the user file, not the shadowing stdlib module."""
    user_code = tmp_path / "user_code"
    user_code.mkdir()
    (user_code / "json.py").write_text(
        "def publish():\n    return 'USER-JSON'\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(user_code))

    assert _api.callable_from_str("json:publish")() == "USER-JSON"
    # The real stdlib json is untouched for everyone else.
    import json as stdlib_json

    assert stdlib_json.dumps({"ok": 1}) == '{"ok": 1}'


def test_import_user_module_does_not_hijack_installed_from_non_user_code(
    tmp_path, monkeypatch
):
    """A same-named file in a NON-``user_code`` folder must not divert an
    installed package to a re-imported synthetic copy -- the user-file
    preference is scoped to ``user_code/`` folders only."""
    (tmp_path / "collections.py").write_text("SENTINEL = 1\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))

    import collections as stdlib_collections

    assert _api._import_user_module("collections") is stdlib_collections


def test_callable_from_str_resolves_transitive_sibling_chain(tmp_path, monkeypatch):
    """The entry imports a sibling that imports a third sibling
    (chain_head -> chain_tail); the whole chain must resolve at runtime from
    the bundle folder."""
    (tmp_path / "chain_tail.py").write_text("bv = 'CHAIN'\n", encoding="utf-8")
    (tmp_path / "chain_head.py").write_text(
        textwrap.dedent(
            """\
            from chain_tail import bv

            av = bv
            """
        ),
        encoding="utf-8",
    )
    (tmp_path / "m.py").write_text(
        textwrap.dedent(
            """\
            from chain_head import av


            def x():
                return av
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    assert _api.callable_from_str("m:x")() == "CHAIN"


def test_callable_from_str_resolves_common_name_sibling(tmp_path, monkeypatch):
    """A sibling with a common non-installed name (``data.py``) resolves."""
    (tmp_path / "data.py").write_text("d = 'DATA'\n", encoding="utf-8")
    (tmp_path / "m.py").write_text(
        "from data import d\n\ndef x():\n    return d\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    assert _api.callable_from_str("m:x")() == "DATA"


def test_callable_from_str_resolves_nested_entry_absolute_from_root(
    tmp_path, monkeypatch
):
    """A nested entry (``pkg/sub/m.py`` recorded ``pkg.sub.m``) importing a
    top-level bundle module absolutely resolves at runtime from the bundle
    folder on ``sys.path``."""
    (tmp_path / "helper.py").write_text("hv = 'H'\n", encoding="utf-8")
    sub = tmp_path / "pkg" / "sub"
    sub.mkdir(parents=True)
    (sub / "m.py").write_text(
        "from helper import hv\n\ndef x():\n    return hv\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    assert _api.callable_from_str("pkg.sub.m:x")() == "H"


# ---------------------------------------------------------------------------
# Plain _api.JsonSerde subclass round-trips
# ---------------------------------------------------------------------------


def test_secret_hydrated_serializes_dehydrated():
    e = m.Secret("DB_PASSWORD")
    d = e.to_dict()
    # A Secret always serializes to the dehydrated ``":secret:"`` marker;
    # the value never lands in the serialized form, so it round-trips back
    # as a dehydrated secret.
    assert d == ":secret:"
    assert m.Secret.from_dict(d) == m.Secret()


def test_secret_dehydrated_round_trips():
    s = m.Secret()
    d = s.to_dict()
    assert d == ":secret:"
    assert m.Secret.from_dict(d) == s


def test_cron_trigger_round_trips():
    t = m.CronTrigger(mask="0 0 * * *")
    d = t.to_dict()
    assert d["kind"] == "trigger"
    assert d["type"].endswith(":CronTrigger")
    assert m.CronTrigger.from_dict(d) == t


def test_round_trip_via_json_string():
    c = _StdlibConn(host="db.example")
    s = c.to_json()
    assert _StdlibConn.from_json(s) == c


# ---------------------------------------------------------------------------
# Polymorphism: abstract base accepts envelope -> concrete instance
# ---------------------------------------------------------------------------


def test_conn_base_resolves_to_concrete_subclass():
    c = _StdlibConn(host="db.example")
    d = c.to_dict()
    # Reconstruct via the base class -- it must dispatch to _StdlibConn.
    back = spi.Conn.from_dict(d)
    assert isinstance(back, _StdlibConn)
    assert back == c


def test_kind_mismatch_rejected():
    c = _StdlibConn(host="db.example")
    d = c.to_dict()
    d["kind"] = m.KIND_SOURCE_DEF  # tampered
    with pytest.raises(Exception, match="kind"):
        spi.Conn.from_dict(d)


def test_secret_rejects_envelope_dict():
    # A Secret only validates from a string (or a Secret instance). Handing it
    # a Conn envelope dict is rejected.
    c = _StdlibConn(host="db.example")
    d = c.to_dict()
    with pytest.raises(Exception, match="expects a string"):
        m.Secret.from_dict(d)


# ---------------------------------------------------------------------------
# _info.PublisherInfo / _info.TransformerInfo / _info.SubscriberInfo round-trip
# ---------------------------------------------------------------------------


def test_publisher_rejects_closure_func():
    p = _build_publisher()

    # Replace func with a closure post-construction to force the dump path.
    def closure(): ...

    object.__setattr__(p, "func", closure)
    with pytest.raises(Exception, match="locally-defined"):
        p.to_dict()


def test_publisher_round_trips_via_json_string():
    p = _info.PublisherInfo(
        func=serde_pub_func,
        source=_SerdeSrc(name="src1"),
        output_tables=["out"],
        trigger_by=None,
        on_tables=None,
    )
    s = p.to_json()
    p2 = _info.PublisherInfo.from_json(s)
    assert p2.func is serde_pub_func
    assert p2.source.name == "src1"


def test_transformer_round_trips():
    t = _info.TransformerInfo(
        func=serde_xform_func,
        input_tables=["in"],
        output_tables=["out"],
        trigger_by=None,
        on_tables=None,
    )
    d = t.to_dict()
    assert d["kind"] == _info.KIND_TRANSFORMER_DEF
    t2 = _info.TransformerInfo.from_dict(d)
    assert t2.func is serde_xform_func
    assert t2.input_tables == ["in"]


def test_subscriber_round_trips():
    s = _info.SubscriberInfo(
        func=serde_sub_func,
        destination=_SerdeDest(name="dest1"),
        input_tables=["in"],
        trigger_by=None,
    )
    d = s.to_dict()
    assert d["kind"] == _info.KIND_SUBSCRIBER_DEF
    assert d["spec"]["destination"]["kind"] == m.KIND_DESTINATION_DEF
    s2 = _info.SubscriberInfo.from_dict(d)
    assert s2.func is serde_sub_func
    assert s2.destination.name == "dest1"


# ---------------------------------------------------------------------------
# Schema migration chain
# ---------------------------------------------------------------------------


def test_migration_chain_walked_to_current_version():
    # 1.0 spec ({"a": 1}) -> walk migrations -> 1.2 spec with all
    # three fields populated.
    envelope = {
        "kind": m.KIND_SOURCE_DEF,
        "apiVersion": "1.0",
        "type": _api.qualified_class(_MigratingSrc),
        "spec": {"a": 1},
    }
    obj = _MigratingSrc.from_dict(envelope)
    assert obj.a == 1
    assert obj.b == 10
    assert obj.c == 100


def test_migration_missing_step_raises():
    envelope = {
        "kind": m.KIND_SOURCE_DEF,
        "apiVersion": "1.0",
        "type": _api.qualified_class(_MissingStepSrc),
        "spec": {"a": 1},
    }
    with pytest.raises(Exception, match="no migration from version"):
        _MissingStepSrc.from_dict(envelope)


# A migration chain that loops 1.0 -> 1.1 -> 1.0 -- should be detected
# rather than walked forever.
@_api.dataclass(ApiErrorCode.API_14)
class _CycleSrc(m.Src):
    a: int


_CycleSrc.__api_version__ = "9.9"  # never reachable
_CycleSrc.__migrations__ = {
    "1.0": ("1.1", lambda s: s),
    "1.1": ("1.0", lambda s: s),
}


def test_migration_cycle_detected():
    envelope = {
        "kind": m.KIND_SOURCE_DEF,
        "apiVersion": "1.0",
        "type": _api.qualified_class(_CycleSrc),
        "spec": {"a": 1},
    }
    with pytest.raises(Exception, match="migration cycle"):
        _CycleSrc.from_dict(envelope)


# ---------------------------------------------------------------------------
# Malformed envelopes (missing required envelope keys) -- the wrap
# validator's structural check (`_ENVELOPE_KEYS <= value.keys()`) must
# reject them rather than fall through to the default validator.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("missing_key", ["kind", "apiVersion", "type", "spec"])
def test_envelope_missing_key_rejected(missing_key):
    c = _StdlibConn(host="db.example")
    envelope = c.to_dict()
    envelope.pop(missing_key)
    with pytest.raises(Exception):
        _StdlibConn.from_dict(envelope)


# ---------------------------------------------------------------------------
# OnTablesAction list serde: a publisher's `on_tables` is a list of
# polymorphic _api.JsonSerde subclasses. Round-trip must preserve concrete
# types in the list.
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_17)
class _MarkAction(m.OnTablesAction):
    label: str


def test_on_tables_action_round_trips_inside_publisher():
    p = _info.PublisherInfo(
        func=serde_pub_func,
        source=_SerdeSrc(name="src1"),
        output_tables=["out"],
        trigger_by=None,
        on_tables=[_MarkAction(label="hello")],
    )
    back = _info.PublisherInfo.from_json(p.to_json())
    assert isinstance(back.on_tables[0], _MarkAction)
    assert back.on_tables[0].label == "hello"


def test_on_tables_action_polymorphic_load_via_base():
    a = _MarkAction(label="hi")
    back = m.OnTablesAction.from_json(a.to_json())
    assert isinstance(back, _MarkAction)
    assert back.label == "hi"


# ---------------------------------------------------------------------------
# Multi-style: connector authors can use stdlib @_api.dataclass / pydantic
# _api.dataclass / BaseModel interchangeably.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("conn_cls", [_StdlibConn, _PdcConn, _BmConn])
def test_conn_round_trip_for_each_authoring_style(conn_cls):
    c = conn_cls(host="db.example", port=6543)
    s = c.to_json()
    back = spi.Conn.from_json(s)  # via the abstract base -- polymorphic dispatch
    assert isinstance(back, conn_cls)
    assert back.host == "db.example"
    assert back.port == 6543


# ---------------------------------------------------------------------------
# Secret constructor: ``Secret()`` is dehydrated, ``Secret("v")`` is
# hydrated. Reading ``.value()`` on a dehydrated secret raises.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value", ["DB_PASSWORD", "_FOO", "x", "MIXED_case_42"])
def test_secret_hydrated_holds_value(value):
    e = m.Secret(value)
    assert e.value() == value


def test_secret_dehydrated_value_raises():
    with pytest.raises(ApiException) as excinfo:
        m.Secret().value()
    assert excinfo.value.api_error is ApiErrorCode.API_11


# ---------------------------------------------------------------------------
# Round-trip through the JSON string form.
# ---------------------------------------------------------------------------


def test_secret_json_round_trips():
    s = m.Secret()
    back = m.Secret.from_json(s.to_json())
    assert isinstance(back, m.Secret)
    assert back == m.Secret()


# ---------------------------------------------------------------------------
# Timezone-aware datetime requirement on Src / Dest / Conn / Trigger.
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _SrcWithDt(m.Src):
    when: datetime


def test_naive_datetime_rejected_on_construction():
    with pytest.raises(ApiException, match="timezone-aware"):
        _SrcWithDt(when=datetime(2026, 1, 1))


def test_tz_aware_datetime_accepted_on_construction():
    s = _SrcWithDt(when=datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert s.when.tzinfo is timezone.utc


def test_naive_iso_string_rejected_after_coercion():
    # Pydantic coerces "2026-01-01T00:00:00" into a naive datetime, then
    # the model validator catches it. The error path runs *after* coercion.
    with pytest.raises(ApiException, match="timezone-aware"):
        _SrcWithDt(when="2026-01-01T00:00:00")


def test_tz_aware_iso_string_accepted_after_coercion():
    s = _SrcWithDt(when="2026-01-01T00:00:00+00:00")
    assert s.when.tzinfo is not None


def test_cron_trigger_round_trips_through_json():
    # CronTrigger has only ``mask`` today (start / end were removed
    # from Trigger when the schema was simplified).
    t = m.CronTrigger(mask="0 0 * * *")
    back = m.CronTrigger.from_json(t.to_json())
    assert back.mask == t.mask


# ---------------------------------------------------------------------------
# `validate` cross-field hook on descriptor subclasses.
# ---------------------------------------------------------------------------


@_api.dataclass(ApiErrorCode.API_14)
class _PortRequiresHostConn(spi.Conn):
    host: str | None = None
    port: int | None = None

    def validate(self):
        if self.port is not None and self.host is None:
            raise ValueError("port set without host")


def testvalidate_hook_runs_on_construction():
    # Inconsistent state -> validate raises -> wrapped as
    # ApiException with the class's API tag.
    with pytest.raises(ApiException) as excinfo:
        _PortRequiresHostConn(port=5432)
    assert excinfo.value.api_error is ApiErrorCode.API_14
    assert "port set without host" in str(excinfo.value)


def testvalidate_hook_silent_when_invariants_hold():
    c = _PortRequiresHostConn(host="localhost", port=5432)
    assert c.host == "localhost"
    assert c.port == 5432


def testvalidate_hook_runs_on_from_json_reload():
    # The hook fires on every construction path, including the one
    # `from_json` uses internally.
    c = _PortRequiresHostConn(host="localhost", port=5432)
    envelope = c.to_dict()
    envelope["spec"]["host"] = None  # tamper -> invariant broken
    import json

    with pytest.raises(Exception, match="port set without host"):
        _PortRequiresHostConn.from_json(json.dumps(envelope))


def test_defaultvalidate_is_no_op():
    # _StdlibConn doesn't override validate; it should construct cleanly.
    c = _StdlibConn(host="db.example")
    assert c.host == "db.example"


def test_naive_datetime_rejected_on_load_from_json():
    # Round-trip: a tampered envelope carrying a naive ISO datetime is
    # rejected on `from_json`. The error surfaces as pydantic's
    # ValidationError (the `_api.dataclass` ApiError-wrapper only fires
    # at construction time, not on `TypeAdapter.validate_json`).
    s = _SrcWithDt(when=datetime(2026, 1, 1, tzinfo=timezone.utc))
    envelope = s.to_dict()
    envelope["spec"]["when"] = "2026-01-01T00:00:00"  # strip the offset
    import json

    with pytest.raises(Exception, match="timezone-aware"):
        _SrcWithDt.from_json(json.dumps(envelope))


# ---------------------------------------------------------------------------
# Version specs -- port of the version-spec tests in
# server/libraries/td-objects/src/parse.rs (regex acceptance only; the
# parsed Version/Versions values are server-side concerns).
# ---------------------------------------------------------------------------

FIXED_ID = "dv20260101-123"


def test_parse_version():
    assert _api.VERSION_REGEX.match("HEAD")
    assert _api.VERSION_REGEX.match("HEAD^")
    assert _api.VERSION_REGEX.match("HEAD~1")
    assert not _api.VERSION_REGEX.match("HEAD~a")
    assert _api.VERSION_REGEX.match("INITIAL")
    assert _api.VERSION_REGEX.match("INITIAL^")
    assert _api.VERSION_REGEX.match("INITIAL~1")
    assert not _api.VERSION_REGEX.match("INITIAL~a")
    assert _api.VERSION_REGEX.match(FIXED_ID)
    assert _api.VERSION_REGEX.match("dv20260101-0000000123")
    assert not _api.VERSION_REGEX.match("A" * 26)


def test_parse_versions():
    assert _api.VERSIONS_REGEX.search("HEAD")
    assert _api.VERSIONS_REGEX.search("HEAD^")
    assert _api.VERSIONS_REGEX.search("HEAD~1")
    assert _api.VERSIONS_REGEX.search("HEAD~1,HEAD")
    assert _api.VERSIONS_REGEX.search("HEAD~1..HEAD")

    assert _api.VERSIONS_REGEX.search("INITIAL")
    assert _api.VERSIONS_REGEX.search("INITIAL^")
    assert _api.VERSIONS_REGEX.search("INITIAL~1")
    assert _api.VERSIONS_REGEX.search("INITIAL~1,INITIAL")
    assert _api.VERSIONS_REGEX.search("INITIAL~1..INITIAL")

    assert _api.VERSIONS_REGEX.search("INITIAL~1,HEAD")
    assert _api.VERSIONS_REGEX.search("INITIAL~1..HEAD")
    assert _api.VERSIONS_REGEX.search("HEAD~1,INITIAL")
    assert _api.VERSIONS_REGEX.search("HEAD~1..INITIAL")

    assert _api.VERSIONS_REGEX.search(FIXED_ID)
    assert _api.VERSIONS_REGEX.search(f"{FIXED_ID},HEAD~2")
    assert _api.VERSIONS_REGEX.search(f"HEAD~2,{FIXED_ID}")
    assert _api.VERSIONS_REGEX.search(f"{FIXED_ID},INITIAL~2")
    assert _api.VERSIONS_REGEX.search(f"INITIAL~2,{FIXED_ID}")

    assert _api.VERSIONS_REGEX.search("NEW")
    assert _api.VERSIONS_REGEX.search(f"{FIXED_ID}..NEW")
    assert _api.VERSIONS_REGEX.search("NEW:5")
    assert _api.VERSIONS_REGEX.search(f"{FIXED_ID}..NEW:2")
    assert _api.VERSIONS_REGEX.search("INITIAL..NEW")
    assert _api.VERSIONS_REGEX.search("INITIAL^^..NEW")
    assert _api.VERSIONS_REGEX.search("INITIAL~3..NEW:1")

    for versions in [
        "HEAD~a",
        "xNEWy",
        "NEWS",
        "NEW..HEAD",
        "HEAD..NEW",
        "HEAD~2..NEW",
        "NEW,HEAD",
        f"NEW..{FIXED_ID}",
        f"{FIXED_ID}.NEW",
        f"{FIXED_ID}~2..NEW",
        "NEW:0",
        "NEW:",
        "NEW:01",
        "NEW:12345678",
        "NEW:2:3",
        "HEAD:2",
        "HEADxxHEAD",
    ]:
        assert not _api.VERSIONS_REGEX.search(versions), versions


def test_parse_versioned_table_ref():
    invalid = [
        " abc",
        "abc ",
        "abc/abc ",
        " abc/abc",
        "abc/abc@",
        "@abc",
        "abc/abc@HEAD..HEAD,HEAD",
        "abc/abc@HEAD..HEAD..HEAD",
        "abc/abc@HEAD~",
        "abc/abc@HEAD,,HEAD",
        "abc/abc@HEAD..NEW",
        "abc/abc@NEW..HEAD",
        "abc/abc@xNEWy",
    ]
    for value in invalid:
        with pytest.raises(ConstraintError):
            _api.COLL_TABLE_VERSIONS_NAME_VALIDATION.validate(value)

    valid = [
        "abc",
        "xyz/abc",
        "xyz/abc@HEAD",
        "xyz/abc@HEAD^^",
        "xyz/abc@HEAD^,HEAD",
        "xyz/abc@HEAD^..HEAD",
        "xyz/abc@HEAD~1",
        "xyz/abc@HEAD~10,HEAD",
        "xyz/abc@HEAD~10..HEAD",
    ]
    for value in valid:
        assert _api.COLL_TABLE_VERSIONS_NAME_VALIDATION.validate(value) == value


def test_parse_valid_versioned_table_refs():
    valid_tables = [
        "table",
        "collection/table",
        "table@HEAD",
        "collection/table@HEAD",
        "collection/table@HEAD^",
        "collection/table@HEAD~1",
        "collection/table@HEAD^^^^,HEAD^,HEAD",
        "collection/table@HEAD^^..HEAD",
        "collection/table@INITIAL",
        "table@INITIAL",
        "collection/table@INITIAL^",
        "collection/table@INITIAL~1",
        "collection/table@INITIAL^^^^,INITIAL^,INITIAL",
        "collection/table@INITIAL^^..INITIAL",
        "collection/table@HEAD^^^^,INITIAL^,INITIAL",
        "collection/table@INITIAL^^..HEAD",
        "collection/table@INITIAL^^^^,HEAD^,INITIAL",
        "collection/table@NEW",
        f"collection/table@{FIXED_ID}",
        f"collection/table@{FIXED_ID}..HEAD",
        f"collection/table@{FIXED_ID}..NEW",
        "collection/table@NEW:3",
        "collection/table@INITIAL~2..NEW:3",
    ]
    for value in valid_tables:
        assert _api.COLL_TABLE_VERSIONS_NAME_VALIDATION.validate(value) == value


def test_reads_several_versions():
    for reference in [
        "table@NEW",
        "table@NEW:1",
        f"table@{FIXED_ID}..NEW",
        "table@INITIAL~2..NEW:3",
        "table@HEAD^..HEAD",
        "table@HEAD^,HEAD",
    ]:
        assert _api.reads_several_versions(reference), reference
    for reference in ["table", "table@HEAD", f"table@{FIXED_ID}"]:
        assert not _api.reads_several_versions(reference), reference


def test_parse_invalid_table_refs():
    invalid_table_refs = [
        "/table",
        "table/",
        "/table/",
        "collection//",
        "collection//table",
        "collection//table/",
        "collection/table/table/",
        "table@head",
        "table@initial",
        "collection/table@HEAD-1",
        "collection/table@INITIAL-1",
        "collection/table@01234567890123456789012",
        # Valid versioned, invalid refs
        "table@HEAD",
        "collection/table@HEAD",
        "collection/table@HEAD^",
        "collection/table@HEAD~1",
        "collection/table@HEAD^^^^,HEAD^,HEAD",
        "collection/table@HEAD^^..HEAD",
        "table@INITIAL",
        "collection/table@INITIAL",
        "collection/table@INITIAL^",
        "collection/table@INITIAL~1",
        "collection/table@INITIAL^^^^,INITIAL^,INITIAL",
        "collection/table@INITIAL^^..INITIAL",
        "collection/table@NEW^",
        "collection/table@NEW..HEAD^",
    ]
    for value in invalid_table_refs:
        with pytest.raises(ConstraintError):
            _api.COLL_TABLE_NAME_VALIDATION.validate(value)


def test_output_table_types_are_the_table_type_values():
    from tabsdatak.dataquality._symbols import TableType

    assert _api._TABLE_TYPES == {table_type.value for table_type in TableType}
    assert _api._REGULAR_TABLE_TYPE == TableType.Regular.value


def test_output_tables_settle_into_names_and_non_regular_types():
    declared = ["a", "b:R", "c:DQD", "d:DQS", "e:DQST"]

    assert _api.settle_output_tables(declared, None) == (
        ["a", "b", "c", "d", "e"],
        {"c": "DQD", "d": "DQS", "e": "DQST"},
    )


def test_output_tables_settle_keeps_the_types_already_taken_out():
    assert _api.settle_output_tables(["a", "b"], {"b": "DQS"}) == (
        ["a", "b"],
        {"b": "DQS"},
    )
    assert _api.settle_output_tables(["a", "b:R"], {"b": "DQS"}) == (["a", "b"], {})


@pytest.mark.parametrize("types", [{"c": "DQS"}, {"a": "X"}])
def test_output_tables_settle_refuses_types_that_do_not_fit(types):
    with pytest.raises(ValueError):
        _api.settle_output_tables(["a", "b"], types)


# --- Batch seconds: the floor and its test backdoor ---------------------

KEY = "batch_max_secs"


@pytest.mark.parametrize(
    "value", [_api.BATCH_FLOOR_SECS, 61, 3_600, _api.SECONDS_BASE - 1]
)
def test_a_plain_value_from_the_floor_up_is_itself(value):
    assert _api.decode_seconds(KEY, value) == value


@pytest.mark.parametrize("seconds", [0, 1, 5, _api.BATCH_FLOOR_SECS - 1])
def test_a_marked_value_is_its_offset_from_the_base(seconds):
    assert _api.decode_seconds(KEY, _api.SECONDS_BASE + seconds) == seconds


def test_a_marked_value_is_warned_of(caplog):
    _api.decode_seconds(KEY, _api.unsafe_seconds(5))
    assert KEY in caplog.text
    assert "5 second(s)" in caplog.text


def test_a_plain_value_is_not_warned_of(caplog):
    _api.decode_seconds(KEY, 120)
    assert caplog.text == ""


@pytest.mark.parametrize("value", [-1, 0, 1, _api.BATCH_FLOOR_SECS - 1])
def test_a_value_below_the_floor_is_rejected_plainly(value):
    with pytest.raises(ValueError) as raised:
        _api.decode_seconds(KEY, value)
    assert str(raised.value) == (
        f"The value of {KEY} must be at least {_api.BATCH_FLOOR_SECS} seconds; "
        f"it is {value}"
    )


@pytest.mark.parametrize(
    "value",
    [
        _api.SECONDS_BASE + _api.BATCH_FLOOR_SECS,
        _api.SECONDS_BASE + _api.BATCH_FLOOR_SECS + 1,
        2**63 - 1,
    ],
)
def test_a_value_past_the_marked_zone_is_out_of_range(value):
    with pytest.raises(ValueError, match="out of range"):
        _api.decode_seconds(KEY, value)


@pytest.mark.parametrize("value", [60.0, "60", True, None])
def test_a_value_that_is_not_a_whole_number_is_rejected(value):
    with pytest.raises(ValueError, match="whole number of seconds"):
        _api.decode_seconds(KEY, value)


@pytest.mark.parametrize("seconds", [-1, _api.BATCH_FLOOR_SECS])
def test_only_seconds_below_the_floor_can_be_marked(seconds):
    with pytest.raises(ValueError):
        _api.unsafe_seconds(seconds)


def test_a_marked_value_round_trips():
    assert _api.decode_seconds(KEY, _api.unsafe_seconds(7)) == 7


# --- path_timestamp -------------------------------------------------------


def test_path_timestamp_uses_only_path_safe_characters():
    stamp = _api.path_timestamp(
        datetime(2026, 6, 4, 8, 34, 28, 376000, tzinfo=timezone.utc)
    )
    assert stamp == "20260604T083428.376Z"
    assert set(stamp) <= set("0123456789T.Z")


def test_path_timestamp_converts_to_utc():
    offset = timezone(timedelta(hours=2))
    stamp = _api.path_timestamp(datetime(2026, 6, 4, 10, 34, 28, tzinfo=offset))
    assert stamp == "20260604T083428.000Z"


def test_path_timestamp_truncates_to_milliseconds():
    stamp = _api.path_timestamp(
        datetime(2026, 6, 4, 8, 34, 28, 376999, tzinfo=timezone.utc)
    )
    assert stamp == "20260604T083428.376Z"
