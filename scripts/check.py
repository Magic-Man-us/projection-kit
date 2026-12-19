"""Local quality gate. Use --matrix before release and --databases for disposable servers."""

import argparse
import hashlib
import os
import subprocess
import tarfile
import tempfile
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
ATTRIBUTION = ("LICENSE", "NOTICE")
TESTS = ("python", "-m", "pytest", "-q", "tests")


def verify_wheel(wheel: Path) -> None:
    """Reject missing, stale or changed package files before running installed tests."""
    source = ROOT / "src"
    expected = {
        path.relative_to(source).as_posix(): path.read_bytes()
        for path in (source / "projection_kit").rglob("*")
        if path.suffix == ".py" or path.name in {"py.typed", "outbound.sql"}
    }
    with ZipFile(wheel) as archive:
        distribution, version, _ = wheel.name.split("-", 2)
        for name in ATTRIBUTION:
            member = f"{distribution}-{version}.dist-info/licenses/{name}"
            if (
                member not in archive.namelist()
                or archive.read(member) != (ROOT / name).read_bytes()
            ):
                raise RuntimeError(f"Missing or changed attribution file: {name}")
        packaged = {
            name: archive.read(name)
            for name in archive.namelist()
            if name.startswith("projection_kit/") and not name.endswith("/")
        }
    changed = sorted(
        k for k in expected.keys() | packaged.keys() if expected.get(k) != packaged.get(k)
    )
    if changed:
        raise RuntimeError(f"Wheel differs from source: {changed}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--matrix",
        action="store_true",
        help="Test Python 3.12-3.14, isolated wheel extras and lowest direct versions on 3.12",
    )
    parser.add_argument(
        "--databases",
        action="store_true",
        help="Use disposable PG_TEST_URL and MYSQL_TEST_URL databases. Tests stop writers.",
    )
    args = parser.parse_args()
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    for key in ("PG_TEST_URL", "MYSQL_TEST_URL"):
        if not args.databases:
            env.pop(key, None)
        elif not env.get(key):
            parser.error(f"--databases requires {key}")
    if not args.databases:
        print("SQLite only. PostgreSQL and MySQL integration tests will skip.", flush=True)

    def uv(*command: str) -> None:
        print("uv", *command, flush=True)
        subprocess.run(["uv", *command], cwd=ROOT, env=env, check=True)

    locked = ("run", "--locked", "--all-extras")
    uv(*locked, "ruff", "check", ".")
    uv(*locked, "ruff", "format", "--check", ".")
    uv(*locked, "mypy")
    with tempfile.TemporaryDirectory() as directory:
        # Build the wheel from a fresh sdist. Setuptools can otherwise reuse
        # retired modules left under build/lib by a previous checkout.
        uv("build", "--out-dir", directory)
        (wheel,) = Path(directory).glob("*.whl")
        verify_wheel(wheel)
        (source,) = Path(directory).glob("*.tar.gz")
        with tarfile.open(source) as archive:
            for name in ATTRIBUTION:
                member = archive.extractfile(f"{source.name.removesuffix('.tar.gz')}/{name}")
                if member is None or member.read() != (ROOT / name).read_bytes():
                    raise RuntimeError(f"Missing or changed source attribution file: {name}")
        print(wheel.name, hashlib.sha256(wheel.read_bytes()).hexdigest(), flush=True)

        # Never let a checkout or editable install satisfy a wheel qualification run.
        versions = ("3.12", "3.13", "3.14") if args.matrix else (None,)
        for version in versions:
            target = str(Path(directory) / (version or "default"))
            env["UV_PROJECT_ENVIRONMENT"] = target
            python = ("--python", version) if version else ()
            uv("sync", "--locked", "--all-extras", "--no-install-project", *python)
            uv("pip", "install", "--python", target, "--no-deps", str(wheel))
            uv("pip", "check", "--python", target)
            uv(
                "run",
                "--no-sync",
                "python",
                "-I",
                "-c",
                "import pathlib, sys, projection_kit as kit; "
                "assert pathlib.Path(kit.__file__).is_relative_to(sys.prefix), kit.__file__",
            )
            uv("run", "--no-sync", *TESTS)
        if not args.matrix:
            return
        env.pop("UV_PROJECT_ENVIRONMENT")
        requirements = str(Path(directory) / "minimum.txt")
        uv(
            "pip",
            "compile",
            "pyproject.toml",
            "--python",
            "3.12",
            "--resolution",
            "lowest-direct",
            "--extra",
            "http",
            "--extra",
            "client",
            "--extra",
            "documents",
            "--extra",
            "postgresql",
            "--extra",
            "mysql",
            "--extra",
            "telemetry",
            "--extra",
            "settings",
            "--quiet",
            "--output-file",
            requirements,
        )
        isolated = ("run", "--no-project", "--isolated", "--python", "3.12", "--with")
        uv(*isolated, str(wheel), "python", "-m", "examples.tickets")
        # Each extra must work without dependencies supplied by the development group.
        for extra, imports in {
            "client": "projection_kit.workspace.client",
            "settings": "projection_kit.configuration.environment",
            "documents": "projection_kit.documents.repository, aiosqlite",
            "http": "projection_kit.transport.api, uvicorn",
            "http,documents": "projection_kit.transport.write_api",
            "postgresql": "projection_kit.storage.sql, projection_kit.destinations.postgresql, projection_kit.emissions.outbox, psycopg",
            "mysql": "projection_kit.storage.sql, asyncmy, cryptography",
            "server": "projection_kit.transport.api, projection_kit.storage.sql, projection_kit.destinations.postgresql, psycopg, asyncmy",
            "telemetry": (
                "projection_kit.observability.reporting, opentelemetry.sdk.trace, "
                "opentelemetry.exporter.otlp.proto.http.trace_exporter"
            ),
        }.items():
            uv(
                *isolated,
                f"projection-kit[{extra}] @ {wheel.as_uri()}",
                "python",
                "-c",
                f"import {imports}",
            )
        # PyYAML 6.0 has no Python 3.12 wheel and its source build needs Cython 0.29.
        constraints = Path(directory) / "build-constraints.txt"
        constraints.write_text("Cython<3\n", encoding="utf-8")
        target = str(Path(directory) / "minimum")
        env["UV_PROJECT_ENVIRONMENT"] = target
        uv("venv", "--python", "3.12", target)
        uv(
            "pip",
            "install",
            "--python",
            target,
            "--build-constraint",
            str(constraints),
            str(wheel),
            "-r",
            requirements,
            "pytest>=9,<10",
        )
        uv("pip", "check", "--python", target)
        uv("run", "--no-sync", *TESTS)


if __name__ == "__main__":
    main()
