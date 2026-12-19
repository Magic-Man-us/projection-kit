"""Check ownership and import direction against the package that pytest is using."""

import ast
from graphlib import TopologicalSorter
from importlib import import_module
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


def test_root_modules_only_forward_supported_imports() -> None:
    """Each historical path must expose the owner's actual objects and declared names."""
    for file in PACKAGE.glob("*.py"):
        body = ast.parse(file.read_text()).body
        if file.stem == "__init__":
            assert not any(
                isinstance(n, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) for n in body
            )
            continue
        assert isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant), file
        public = import_module(f"projection_kit.{file.stem}")
        names = set()
        for statement in body[1:]:
            if isinstance(statement, ast.Assign):
                assert [ast.unparse(name) for name in statement.targets] == ["__all__"]
                assert ast.literal_eval(statement.value) == public.__all__
                continue
            assert isinstance(statement, ast.ImportFrom), file
            assert statement.level == 1 and statement.module
            assert statement.module.split(".")[0] in DEPENDENCIES
            owner = import_module(f"projection_kit.{statement.module}")
            for alias in statement.names:
                assert alias.asname in (None, alias.name)
                assert getattr(public, alias.name) is getattr(owner, alias.name)
                names.add(alias.name)
        assert names - {"__all__"} == set(public.__all__), file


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
