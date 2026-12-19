"""Check ownership and import direction against the package that pytest is using."""

import ast
from graphlib import TopologicalSorter
from importlib.util import resolve_name
from pathlib import Path

import pytest

import projection_kit

pytestmark = pytest.mark.unit
PACKAGE = Path(projection_kit.__file__).parent

# Keep these dependency budgets at the level a contributor can reason about.
# A dotted target permits one specific collaboration across an owner boundary.
DEPENDENCIES = {
    "contracts": {"synchronization.history"},
    "configuration": {"contracts"},
    "synchronization": {"contracts"},
    "observability": {"contracts"},
    "merkle": {"contracts", "observability"},
    "publication": {
        "configuration",
        "contracts",
        "ingestion.polling",
        "merkle",
        "observability",
        "recovery",
        "storage",
        "synchronization",
    },
    "storage": {
        "configuration",
        "contracts",
        "merkle",
        "observability",
        "publication.batch",
        "publication.live",
        "publication.snapshots",
        "recovery.metadata",
        "synchronization",
    },
    "ingestion": {"configuration", "contracts", "observability", "publication"},
    "recovery": {
        "configuration",
        "contracts",
        "merkle",
        "observability",
        "publication.live",
        "synchronization",
    },
    "replica": {
        "contracts",
        "merkle",
        "observability",
        "recovery.limits",
        "recovery.protocol",
        "storage.sqlite",
    },
    "query": {"contracts", "replica.sqlite", "storage.sqlite"},
    "workspace": {
        "configuration",
        "contracts",
        "observability",
        "query",
        "recovery.protocol",
        "replica",
        "storage.sqlite",
        "synchronization.tasks",
    },
    "documents": {"contracts", "ingestion.inventory"},
    "destinations": {"configuration", "contracts", "publication"},
    "emissions": {
        "contracts",
        "destinations.delivery",
        "destinations.postgresql",
        "ingestion.scheduling",
    },
    "transport": {
        "configuration",
        "contracts",
        "documents",
        "observability",
        "publication.live",
        "recovery",
        "synchronization.receipts",
    },
}


def test_package_layout_has_no_forwarders() -> None:
    """Only the root provides an entry point. Every subpackage imports directly."""
    assert {p.name for p in PACKAGE.glob("*.py")} == {"__init__.py"}
    for path in PACKAGE.glob("*/__init__.py"):
        source = ast.parse(path.read_text())
        assert ast.get_docstring(source) and len(source.body) == 1, path
    for path in PACKAGE.glob("*/*.py"):
        if path.name == "__init__.py":
            continue
        body = ast.parse(path.read_text()).body
        assert any(
            isinstance(
                n,
                (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef, ast.TypeAlias, ast.AnnAssign),
            )
            or (isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) != "__all__")
            for n in body
        ), path


def test_module_dependencies() -> None:
    """Include local imports and package initializers. Ignore annotation-only dependencies."""
    files = {
        ".".join(path.relative_to(PACKAGE).with_suffix("").parts).removesuffix(".__init__"): path
        for path in PACKAGE.glob("*/**/*.py")
    }
    assert {module.split(".")[0] for module in files} == DEPENDENCIES.keys()
    graph: dict[str, set[str]] = {}
    for module, file in files.items():
        owner = module.split(".")[0]
        package = module if file.name == "__init__.py" else module.rpartition(".")[0]
        source = ast.parse(file.read_text())
        for node in ast.walk(source):
            if (
                isinstance(node, ast.If)
                and isinstance(node.test, ast.Name)
                and node.test.id == "TYPE_CHECKING"
            ):
                node.body.clear()
        imports = graph[module] = set()
        for node in ast.walk(source):
            if isinstance(node, ast.Import):
                assert not any(a.name.split(".")[0] == "projection_kit" for a in node.names), file
            if not isinstance(node, ast.ImportFrom):
                continue
            if not node.level:
                assert not (node.module or "").startswith("projection_kit"), file
                continue
            base = resolve_name("." * node.level + (node.module or ""), "projection_kit." + package)
            base = base.removeprefix("projection_kit.")
            for alias in node.names:
                child = f"{base}.{alias.name}"
                target = child if child in files else base
                assert target in files, (module, target)
                dependency = target.split(".")[0]
                if dependency != owner:
                    assert not alias.name.startswith("_"), (module, target, alias.name)
                    assert {dependency, target} & DEPENDENCIES[owner], (module, target)
                    imports.add(dependency)
                imports.add(target)
    # Cycles raise CycleError with the actual path, including deferred imports.
    tuple(TopologicalSorter(graph).static_order())
