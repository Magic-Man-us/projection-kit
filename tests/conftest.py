"""Local checks are the default. Selecting live by marker alone never grants access."""

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--run-benchmarks", action="store_true", help="Run sustained local loads")
    parser.addoption("--run-live", action="store_true", help="Allow explicitly marked live tests")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    for item in items:
        groups = [name for name in ("unit", "integration", "live") if item.get_closest_marker(name)]
        if len(groups) != 1:
            raise pytest.UsageError(f"Choose one test group for {item.nodeid}")
        if item.get_closest_marker("live") and not config.getoption("--run-live"):
            item.add_marker(pytest.mark.skip(reason="requires --run-live"))
        if item.get_closest_marker("benchmark") and not config.getoption("--run-benchmarks"):
            item.add_marker(pytest.mark.skip(reason="requires --run-benchmarks"))
