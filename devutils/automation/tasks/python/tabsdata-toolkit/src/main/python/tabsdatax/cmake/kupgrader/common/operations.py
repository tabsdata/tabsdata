#
# Copyright 2026 Tabsdata Inc.
#

import re
from dataclasses import dataclass, field
from typing import Any

QUOTED = '"'
DERIVED_PORT = "port"
DERIVED_VALUE = "value"
MINIMUM_DERIVED_LENGTH = 4
EVERY_ITEM = "[*]"

USER_OWNED_MAPPINGS: dict[tuple[str, str], frozenset[tuple[str, ...]]] = {
    ("configs", "tabsdata.yaml"): frozenset({("pods", "global", "envs")}),
}

SETTLED = re.compile(r"^\$\{\{(?:literal|system):[^}]+\}\}$")

Donors = dict[str, tuple[str, tuple[str, ...]]]

NO_DONORS: Donors = {}


@dataclass
class Operation:
    op: str
    fields: dict[str, Any]

    def rendered(self) -> dict[str, Any]:
        return {"op": self.op, **self.fields}


@dataclass
class Gap:
    leaf: str
    shape: str
    detail: str


@dataclass
class Synthesis:
    operations: list[Operation] = field(default_factory=list)
    gaps: list[Gap] = field(default_factory=list)

    @property
    def expressible(self) -> bool:
        return not self.gaps


def quote_segment(segment: str) -> str:
    return f"{QUOTED}{segment}{QUOTED}" if "." in segment else segment


def render_leaf(path: tuple[str, ...]) -> str:
    return ".".join(quote_segment(segment) for segment in path)


def is_mapping(value: Any) -> bool:
    return isinstance(value, dict)


def is_sequence(value: Any) -> bool:
    return isinstance(value, list)


def flat_mapping(value: Any) -> bool:
    return (
        is_mapping(value)
        and bool(value)
        and not any(is_mapping(child) or is_sequence(child) for child in value.values())
    )


def nested_under(previous: Any, current: Any) -> str | None:
    if not flat_mapping(previous) or not is_mapping(current):
        return None
    if any(key in previous for key in current):
        return None
    for key, value in current.items():
        if is_mapping(value) and set(value) == set(previous):
            return key
    return None


def sequence_gap(path: tuple[str, ...], previous: Any, current: Any) -> Gap:
    leaf = render_leaf(path) or "<document>"
    if not is_sequence(previous) or not is_sequence(current):
        return Gap(
            leaf=leaf,
            shape="Sequence replaced a scalar or mapping",
            detail=(
                "The value changed shape between a sequence and something else. "
                "An operation able to rewrite a whole node is required."
            ),
        )
    if len(current) > len(previous) and current[: len(previous)] == previous:
        added = len(current) - len(previous)
        return Gap(
            leaf=leaf,
            shape="Sequence items appended",
            detail=(
                f"{added} item(s) were appended. An operation able to append an "
                "item to a sequence when it is absent is required."
            ),
        )
    if len(current) < len(previous) and previous[: len(current)] == current:
        return Gap(
            leaf=leaf,
            shape="Sequence items removed",
            detail=(
                f"{len(previous) - len(current)} trailing item(s) were removed. An "
                "operation able to remove a sequence item is required."
            ),
        )
    return Gap(
        leaf=leaf,
        shape="Sequence items changed",
        detail=(
            "Items were inserted, reordered or rewritten. An operation able to "
            "address a sequence item is required."
        ),
    )


def settled_leaves(
    document: Any, path: tuple[str, ...] = ()
) -> list[tuple[str, tuple[str, ...]]]:
    if isinstance(document, str):
        return [(document, path)] if SETTLED.match(document) else []
    if not is_mapping(document):
        return []
    return [
        leaf
        for key, value in document.items()
        for leaf in settled_leaves(value, (*path, str(key)))
    ]


def donor_of(donors: Donors, value: Any) -> tuple[str, tuple[str, ...]] | None:
    return donors.get(value) if isinstance(value, str) else None


def user_owned_mappings(family: str, bundle: str) -> frozenset[tuple[str, ...]]:
    return USER_OWNED_MAPPINGS.get((family, bundle), frozenset())


def synthesize(
    previous: Any,
    current: Any,
    user_owned: frozenset[tuple[str, ...]] = frozenset(),
    donors: Donors = NO_DONORS,
) -> Synthesis:
    synthesis = Synthesis()
    walk(synthesis, (), previous, current, user_owned, donors)
    return synthesis


def walk(
    synthesis: Synthesis,
    path: tuple[str, ...],
    previous: Any,
    current: Any,
    user_owned: frozenset[tuple[str, ...]],
    donors: Donors,
) -> None:
    if previous == current:
        return

    if is_mapping(previous) and is_mapping(current):
        walk_mapping(synthesis, path, previous, current, user_owned, donors)
        return

    if is_sequence(previous) or is_sequence(current):
        derived = derived_items(path, previous, current)
        if derived is not None:
            synthesis.operations.extend(derived)
            return
        children = item_children(path, previous, current)
        if children is not None:
            synthesis.operations.extend(children)
            return
        synthesis.gaps.append(sequence_gap(path, previous, current))
        return

    synthesis.operations.append(
        Operation(
            op="modify-leaf-value-if",
            fields={"leaf": render_leaf(path), "from": previous, "to": current},
        )
    )


def split_authority(text: str) -> tuple[str, str] | None:
    if text.startswith("["):
        end = text.find("]")
        if end < 0 or text[end + 1 : end + 2] != ":":
            return None
        return text[: end + 1], text[end + 2 :]
    host, separator, port = text.partition(":")
    return (host, port) if separator else None


def derivation_of(path: tuple[str, ...], previous: list, item: Any) -> Operation | None:
    if not isinstance(item, str):
        return None
    authority = split_authority(item)
    if authority is None:
        return None
    host, port = authority
    for source in previous:
        if not isinstance(source, str):
            continue
        origin = split_authority(source)
        if origin is None or origin[1] != port or origin[0] == host:
            continue
        return Operation(
            op="derive-item-if-missing",
            fields={
                "leaf": render_leaf(path),
                "pattern": f"^{re.escape(origin[0])}:(?<{DERIVED_PORT}>.+)$",
                "item": f"{host}:${{{DERIVED_PORT}}}",
            },
        )
    return None


def derived_items(
    path: tuple[str, ...], previous: Any, current: Any
) -> list[Operation] | None:
    if not is_sequence(previous) or not is_sequence(current):
        return None
    if len(current) <= len(previous) or current[: len(previous)] != previous:
        return None
    operations = []
    for item in current[len(previous) :]:
        operation = derivation_of(path, previous, item)
        if operation is None:
            return None
        operations.append(operation)
    return operations


def added_children(previous: Any, current: Any) -> dict | None:
    if not is_mapping(previous) or not is_mapping(current):
        return None
    if any(
        key not in current or current[key] != value for key, value in previous.items()
    ):
        return None
    return {key: value for key, value in current.items() if key not in previous}


def item_children(
    path: tuple[str, ...], previous: Any, current: Any
) -> list[Operation] | None:
    if not is_sequence(previous) or not is_sequence(current):
        return None
    if not previous or len(previous) != len(current):
        return None
    added = [added_children(before, after) for before, after in zip(previous, current)]
    if any(children is None for children in added):
        return None
    if not added[0] or any(children != added[0] for children in added):
        return None
    leaf = f"{render_leaf(path)}{EVERY_ITEM}"
    return [
        Operation(
            op="insert-child-if-missing",
            fields={"leaf": leaf, "child": child, "value": value},
        )
        for child, value in added[0].items()
    ]


def scalar_text(value: Any) -> str | None:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    return str(value)


def holds(value: Any, text: str) -> bool:
    if isinstance(value, str):
        return text in value
    if is_sequence(value):
        return any(holds(item, text) for item in value)
    if is_mapping(value):
        return any(holds(item, text) for item in value.values())
    return False


def templated(value: Any, text: str) -> Any:
    if isinstance(value, str):
        return value.replace(text, f"${{{DERIVED_VALUE}}}")
    if is_sequence(value):
        return [templated(item, text) for item in value]
    if is_mapping(value):
        return {key: templated(item, text) for key, item in value.items()}
    return value


def moved_from(previous: dict, removed: list, value: Any) -> Any | None:
    for key in removed:
        text = scalar_text(previous[key])
        if (
            text is not None
            and len(text) >= MINIMUM_DERIVED_LENGTH
            and holds(value, text)
        ):
            return key
    return None


def walk_mapping(
    synthesis: Synthesis,
    path: tuple[str, ...],
    previous: dict,
    current: dict,
    user_owned: frozenset[tuple[str, ...]],
    donors: Donors,
) -> None:
    under = nested_under(previous, current)
    if under is not None:
        synthesis.operations.append(
            Operation(
                op="nest-children-if-flat",
                fields={"leaf": render_leaf(path), "under": under},
            )
        )
        previous = {under: previous}

    removed = [key for key in previous if key not in current]

    keys = list(current)
    for position, key in enumerate(keys):
        if key in previous:
            walk(
                synthesis,
                (*path, str(key)),
                previous[key],
                current[key],
                user_owned,
                donors,
            )
            continue

        donor = donor_of(donors, current[key])
        if donor is not None:
            file, leaf = donor
            synthesis.operations.append(
                Operation(
                    op="copy-child-if-missing",
                    fields={
                        "leaf": render_leaf(path),
                        "child": str(key),
                        "from": {"file": file, "leaf": render_leaf(leaf)},
                    },
                )
            )
            continue

        source = moved_from(previous, removed, current[key])
        if source is not None:
            synthesis.operations.append(
                Operation(
                    op="derive-sibling-if-existing",
                    fields={
                        "leaf": render_leaf((*path, str(source))),
                        "pattern": f"^(?<{DERIVED_VALUE}>.+)$",
                        "sibling": str(key),
                        "placement": "before",
                        "value": templated(
                            current[key], scalar_text(previous[source]) or ""
                        ),
                    },
                )
            )
            continue

        anchor = None if path in user_owned else anchor_of(keys, position, previous)
        if anchor is None:
            synthesis.operations.append(
                Operation(
                    op="insert-child-if-missing",
                    fields={
                        "leaf": render_leaf(path),
                        "child": str(key),
                        "value": current[key],
                    },
                )
            )
            continue

        sibling, placement = anchor
        synthesis.operations.append(
            Operation(
                op="insert-sibling-if-existing",
                fields={
                    "leaf": render_leaf((*path, str(sibling))),
                    "sibling": str(key),
                    "placement": placement,
                    "value": current[key],
                },
            )
        )

    for key in removed:
        synthesis.operations.append(
            Operation(
                op="remove-leaf-if", fields={"leaf": render_leaf((*path, str(key)))}
            )
        )


def anchor_of(keys: list, position: int, previous: dict) -> tuple[Any, str] | None:
    for offset in range(position - 1, -1, -1):
        if keys[offset] in previous:
            return keys[offset], "after"
    for offset in range(position + 1, len(keys)):
        if keys[offset] in previous:
            return keys[offset], "before"
    return None
