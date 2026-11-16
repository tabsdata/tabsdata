#
# Copyright 2026 Tabsdata Inc.
#

from dataclasses import dataclass

import yaml

from tabsdatax.cmake.kupgrader.common.actions import Action, Form, Plan
from tabsdatax.cmake.kupgrader.common.inventory import Bundle
from tabsdatax.cmake.kupgrader.common.naming import is_schema, parse_name
from tabsdatax.cmake.kupgrader.common.operations import (
    NO_DONORS,
    Donors,
    Gap,
    Synthesis,
    settled_leaves,
    synthesize,
    user_owned_mappings,
)
from tabsdatax.cmake.kupgrader.common.renames import rename_operations, renamed
from tabsdatax.cmake.kupgrader.common.requirements import (
    is_requirements,
    synthesize_requirements,
)

RESOLVED_FAMILY = "resolved/configs"
RESOLVED_SOURCE_FAMILY = "configs"


@dataclass
class Change:
    family: str
    bundle: str
    name: str
    synthesis: Synthesis


def textual_gap(name: str) -> Gap:
    return Gap(
        leaf="<file>",
        shape="Text file modified",
        detail=(
            f"'{name}' is neither YAML nor a requirements file, so its change "
            "cannot be derived. Only 'modify-text-if' could express it."
        ),
    )


def synthesize_textual(name: str, previous: str, current: str) -> Synthesis:
    if is_requirements(name):
        return synthesize_requirements(previous, current)
    return Synthesis(gaps=[textual_gap(name)])


def synthesize_yaml(
    previous: str,
    current: str,
    renames: dict[str, str],
    user_owned: frozenset[tuple[str, ...]] = frozenset(),
    donors: Donors = NO_DONORS,
) -> Synthesis:
    synthesis = synthesize(
        yaml.safe_load(renamed(previous, renames)),
        yaml.safe_load(current),
        user_owned,
        donors,
    )
    synthesis.operations = [
        *rename_operations(previous, renames),
        *synthesis.operations,
    ]
    return synthesis


def donors_of(bundles: list[Bundle], family: str, bundle: str, name: str) -> Donors:
    """The values an instance settled when it was created, as the other files
    of the family held them in the previous version: a file that gains one of
    them copies it from there, since its placeholder is resolved no more."""
    tokens = parse_name(name).tokens
    donors: Donors = {}
    for other in bundles:
        if other.family != family or other.name == bundle or is_schema(other.name):
            continue
        held = {
            parse_name(variant.name).tokens: variant.previous
            for variant in other.variants
            if variant.previous is not None and variant.parsable
        }
        source = held.get(tokens) or held.get(())
        if source is None:
            continue
        for value, leaf in settled_leaves(
            yaml.safe_load(source.read_text(encoding="utf-8"))
        ):
            donors.setdefault(value, (other.name, leaf))
    return donors


def synthesize_plans(
    plans: list[Plan], bundles: list[Bundle], renames: dict[str, str]
) -> list[Change]:
    changes = []
    for plan in plans:
        for decision in plan.decisions:
            if decision.action is not Action.MODIFY:
                continue
            variant = decision.variant
            if variant.previous is None or variant.current is None:
                raise ValueError(
                    f"The variant '{variant.name}' of bundle '{plan.name}' is modified "
                    "but holds no file on both sides"
                )
            if not variant.parsable:
                changes.append(
                    Change(
                        family=plan.family,
                        bundle=plan.name,
                        name=variant.name,
                        synthesis=synthesize_textual(
                            variant.name,
                            variant.previous.read_text(),
                            variant.current.read_text(),
                        ),
                    )
                )
                continue
            changes.append(
                Change(
                    family=plan.family,
                    bundle=plan.name,
                    name=variant.name,
                    synthesis=synthesize_yaml(
                        variant.previous.read_text(),
                        variant.current.read_text(),
                        renames,
                        user_owned_mappings(plan.family, plan.name),
                        donors_of(bundles, plan.family, plan.name, variant.name),
                    ),
                )
            )
    return changes


def winner(files: dict, provider: str):
    for name, path in files.items():
        if provider in parse_name(name).tokens:
            return name, path
    for name, path in files.items():
        if not parse_name(name).tokens:
            return name, path
    return None


def synthesize_resolved(bundles: list[Bundle], renames: dict[str, str]) -> list[Change]:
    changes = []
    for bundle in bundles:
        if bundle.family != RESOLVED_SOURCE_FAMILY or is_schema(bundle.name):
            continue
        previous = {v.name: v.previous for v in bundle.variants if v.previous}
        current = {v.name: v.current for v in bundle.variants if v.current}
        providers = sorted({
            token for v in bundle.variants for token in parse_name(v.name).tokens
        })
        for provider in providers:
            old, new = winner(previous, provider), winner(current, provider)
            if old is None or new is None or old[0] == new[0]:
                continue
            changes.append(
                Change(
                    family=RESOLVED_FAMILY,
                    bundle=bundle.name,
                    name=new[0],
                    synthesis=synthesize_yaml(
                        old[1].read_text(),
                        new[1].read_text(),
                        renames,
                        user_owned_mappings(RESOLVED_SOURCE_FAMILY, bundle.name),
                    ),
                )
            )
    return changes


def settle_forms(plans: list[Plan], changes: list[Change]) -> None:
    for plan in plans:
        if plan.form is not Form.GENERIC:
            continue
        rendered = [
            [operation.rendered() for operation in change.synthesis.operations]
            for change in changes
            if change.family == plan.family and change.bundle == plan.name
        ]
        if any(operations != rendered[0] for operations in rendered):
            plan.form = Form.VERBOSE
            plan.reason = "The variants need different changes"
