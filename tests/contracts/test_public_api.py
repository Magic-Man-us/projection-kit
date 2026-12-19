"""Keep the documented import surface and editor help aligned with the wheel."""

import ast
import inspect
import re
import textwrap
from importlib import import_module
from pathlib import Path
from typing import get_type_hints

import pytest
from pydantic import BaseModel

import projection_kit as kit
from projection_kit.contracts import errors
from projection_kit.workspace.client import ProjectionClient

pytestmark = pytest.mark.unit
ROOT = Path(__file__).resolve().parents[2]
PUBLIC = {
    "Observation",
    "Page",
    "Projection",
    "ProjectionError",
    "Row",
    "SQLite",
    "Scope",
    "Server",
    "Settings",
    "open_projection",
}


def test_import_contract() -> None:
    assert set(kit.__all__) == PUBLIC and len(kit.__all__) == len(PUBLIC)
    symbols = {k for k, v in vars(kit).items() if not k.startswith("_") and callable(v)}
    assert symbols == PUBLIC
    for name in symbols:
        assert getattr(kit, name).__doc__, name


PROTOCOL_METHODS = {"__call__", "__enter__", "__exit__", "__aenter__", "__aexit__"}
PUBLIC_ERRORS = {
    *errors.__all__,
    "ProjectionError",
    "ValueError",
    "TypeError",
    "RuntimeError",
    "FileNotFoundError",
    "ImportError",
    "ModuleNotFoundError",
    "TimeoutError",
    "CancelledError",
    "ValidationError",
}


def direct_errors(target: object) -> set[str]:
    """Check explicit public exceptions in kit code, excluding nested callbacks."""
    assert callable(target)
    impl = inspect.unwrap(target.__init__ if inspect.isclass(target) else target)
    if (
        not inspect.isfunction(impl)
        or not impl.__module__.startswith("projection_kit")
        or impl.__code__.co_filename.startswith("<")
    ):
        return set()
    node = ast.parse(textwrap.dedent(inspect.getsource(impl))).body[0]
    assert isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    pending: list[ast.AST] = list(node.body)
    names: set[str] = set()
    while pending:
        item = pending.pop()
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        if isinstance(item, ast.Raise) and item.exc:
            error = item.exc.func if isinstance(item.exc, ast.Call) else item.exc
            names.add(ast.unparse(error).split(".")[-1])
        pending.extend(ast.iter_child_nodes(item))
    return names & PUBLIC_ERRORS


def test_help_covers_parameters() -> None:
    """Audit installed exports, including inherited methods and public protocols."""
    reference = (ROOT / "docs/reference.md").read_text()
    table = reference.split("## Public imports")[1].split("\n## ")[0]
    exports = {
        module: set(re.findall(r"`(\w+)`", names))
        for module, names in re.findall(r"^\| `([\w.]+)` \| ([^|]+)\|", table, re.M)
    }
    targets: set[object] = set()
    # Check installed declarations independently of the reference. Ignore
    # third-party objects pulled in by ordinary implementation imports.
    package = Path(kit.__file__).parent
    declared = set()
    for path in package.rglob("*.py"):
        if path.name == "__init__.py":
            continue
        module = ".".join(path.relative_to(package).with_suffix("").parts)
        implementation = import_module(f"projection_kit.{module}")
        assert "__all__" in vars(implementation), module
        namespace: dict[str, object] = {}
        exec(f"from projection_kit.{module} import *", namespace)
        assert namespace.keys() - {"__builtins__"} == exports.get(module, set()), module
        if implementation.__all__:
            declared.add(module)
    assert declared == exports.keys()
    exports[""] = PUBLIC
    seen: set[str] = set()
    for module, supported in exports.items():
        public = import_module(f"projection_kit.{module}") if module else kit
        assert seen.isdisjoint(supported), module
        seen.update(supported)
        names = public.__all__
        assert set(names) == supported, module
        assert names and len(set(names)) == len(names)
        for name in names:
            obj = getattr(public, name)
            if not callable(obj) or not getattr(obj, "__module__", "").startswith("projection_kit"):
                continue
            if module:
                assert obj.__module__ == public.__name__, (module, name)
            assert obj.__doc__, name
            if inspect.isclass(obj):
                if issubclass(obj, BaseModel):
                    hooks = obj.__pydantic_decorators__
                    assert all(
                        key.startswith("_")
                        for key in (*hooks.model_validators, *hooks.field_validators)
                    ), name
                    # A model can accept a field through **data or an alias. Check
                    # the declared field names independently of the constructor.
                    args = (inspect.getdoc(obj) or "").partition("Args:\n")[2].split("\n\n")[0]
                    documented = set(re.findall(r"^    (\w+): +\S", args, re.M))
                    missing = obj.model_fields.keys() - documented
                    assert not missing, (module, name, missing)
                if issubclass(obj, (BaseException, str)):
                    continue
                for base in obj.__mro__:
                    if not base.__module__.startswith("projection_kit"):
                        continue
                    for method, member in vars(base).items():
                        if method.startswith("_") and method not in PROTOCOL_METHODS:
                            continue
                        if isinstance(member, property):
                            assert member.__doc__, (name, method)
                        if isinstance(member, (classmethod, staticmethod)):
                            targets.add(getattr(obj, method))
                        elif inspect.isfunction(member):
                            targets.add(member)
            targets.add(obj)
    for target in targets:
        assert callable(target) and target.__doc__, target
        help_text = inspect.getdoc(target) or ""
        get_type_hints(target.__init__ if inspect.isclass(target) else target)
        signature = inspect.signature(target)
        if not inspect.isclass(target) and signature.return_annotation not in (
            None,
            type(None),
            "None",
        ):
            implementation = inspect.unwrap(target)
            generator = inspect.isgeneratorfunction(implementation) or inspect.isasyncgenfunction(
                implementation
            )
            section = "Yields" if generator else "(?:Returns|Yields)"
            assert re.search(rf"^{section}:\n +\S", help_text, re.M), target
        for error in direct_errors(target):
            raises = help_text.partition("\nRaises:\n")[2]
            assert re.search(rf"^ +(?:\w+\.)?{error}: +\S", raises, re.M), (target, error)
        for name, param in signature.parameters.items():
            if name in {"self", "cls"} or name.startswith("_"):
                continue
            if inspect.isclass(target) and target.__init__.__module__ == "typing":
                # Protocol constructors inherit typing's synthetic *args and **kwargs.
                continue
            prefix = ""
            if param.kind == param.VAR_POSITIONAL:
                prefix = "*"
            elif param.kind == param.VAR_KEYWORD:
                prefix = "**"
            label = re.escape(prefix + name)
            assert re.search(rf"^ +{label}: +\S", help_text, re.M), (target, name)


def test_recovery_invariants_have_help() -> None:
    from projection_kit.merkle import tree as merkle
    from projection_kit.recovery import checkpoint, index, protocol, stream
    from projection_kit.replica import index as replica_index
    from projection_kit.replica.group import ReplicaGroup, query_data
    from projection_kit.replica.sqlite import Replica

    for operation in (
        query_data,
        ReplicaGroup._answer,
        ReplicaGroup._patch,
        ProjectionClient._open,
        ProjectionClient._run,
        ProjectionClient._stream,
        ProjectionClient._state,
        ProjectionClient._clear,
        ProjectionClient._accepted,
        ProjectionClient._index_plans,
        ProjectionClient._finish_replicas,
        checkpoint.restore,
        checkpoint.Restored.select,
        checkpoint.BranchCache.read,
        merkle._split,
        merkle.update_tree,
        replica_index.inventory,
        replica_index.refresh,
        replica_index.audit,
        stream._patch,
        stream.repair,
        protocol.Tree.build,
        protocol.Tree.answer,
        index.Index._apply,
        Replica._repair,
        Replica._answer,
        Replica._install_repair,
    ):
        assert operation.__doc__, operation.__qualname__


def test_removed_entry_points_have_no_aliases() -> None:
    from projection_kit.contracts.models import Contracts
    from projection_kit.ingestion import scheduling
    from projection_kit.observability.signals import Telemetry
    from projection_kit.replica import group
    from projection_kit.storage import sql
    from projection_kit.transport.channels import Channel

    assert inspect.isabstract(Channel) and inspect.isabstract(group.ReplicaBinding)
    assert not hasattr(scheduling, "PollingJob")
    assert not hasattr(sql, "SqlProjection")
    assert not hasattr(group, "Destination")
    assert not hasattr(Contracts, "history")
    assert (
        not {"operation", "count", "seconds", "queued", "subscribers", "utilization"}
        & vars(Telemetry).keys()
    )
