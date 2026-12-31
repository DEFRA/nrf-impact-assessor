#!/usr/bin/env python3
"""Check that core, nutrient and GCN each work as a separately installed package.

Builds a wheel for each package in ``packages/`` and installs each one into its
own clean virtual environment. In each environment it then checks imports,
declared dependencies and the package's own tests. The code is only read.

GCN still lives in ``app/gcn``, so its files are copied with their imports
renamed to the published name.

Dependencies install at the versions in ``uv.lock``, so this does not test the
oldest or newest versions each package allows.

    uv run python scripts/check_package_isolation.py
    uv run python scripts/check_package_isolation.py --database-url postgresql+psycopg2://...

``--database-url`` also compares each assessment's outputs with the golden
files. It must point at a database holding only ``tests/data/fixtures/``, see
``scripts/capture_golden_outputs.py``.
"""

import argparse
import ast
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PYPROJECT = "pyproject.toml"

# Service and cloud libraries that installing an assessment must not bring in.
SERVICE_ONLY = {"boto3", "fastapi", "moto", "pymongo", "uvicorn", "alembic"}
# Distributions whose import name differs from their own name.
IMPORT_NAMES = {"psycopg2-binary": "psycopg2"}
# Needed at runtime but never imported by name: SQLAlchemy loads the driver.
# LOAD_DRIVER checks it is installed.
LOADED_INDIRECTLY = {"psycopg2"}
# Settings that would change what a package does or which code it imports.
CLEARED_SETTINGS = (
    "PYTHONPATH",
    "VIRTUAL_ENV",
    "IAT_",
    "GS_",
    "SUDS_",
    "GCN_",
    "SPATIAL_CACHE_",
    "DEBUG_OUTPUT",
)


@dataclass(frozen=True)
class Package:
    name: str
    source: str
    module: str
    tests: tuple[str, ...]
    needs_core: bool = True


CORE_SOURCE = "packages/nrf-impact-core/src/nrf_impact_core"
NUTRIENT_SOURCE = "packages/nrf-nutrient/src/nrf_nutrient"
PACKAGES = (
    Package(
        "nrf-impact-core",
        CORE_SOURCE,
        "nrf_impact_core",
        ("packages/nrf-impact-core/tests",),
        needs_core=False,
    ),
    Package(
        "nrf-nutrient",
        NUTRIENT_SOURCE,
        "nrf_nutrient",
        ("packages/nrf-nutrient/tests",),
    ),
    Package(
        "nrf-gcn",
        "app/gcn",
        "nrf_gcn",
        ("tests/unit/gcn", "tests/unit/repositories/test_repository_cache.py"),
    ),
)

IMPORT_EVERY_MODULE = """
import importlib, pkgutil, sys
package = importlib.import_module(sys.argv[1])
names = [m.name for m in pkgutil.walk_packages(package.__path__, package.__name__ + ".")]
for name in names:
    importlib.import_module(name)
assert "app" not in sys.modules, "imported the service"
assert package.__file__.startswith(sys.prefix), package.__file__
print(f"{len(names) + 1} modules imported")
"""


LOAD_DRIVER = """
from nrf_impact_core.repository import Repository
Repository.from_url("postgresql+psycopg2://localhost/unused").close()
print("psycopg2 loads")
"""


def run(
    *command: str | Path, cwd: Path, extra_env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed commands built in this file
        [str(part) for part in command],
        cwd=cwd,
        env={
            key: value
            for key, value in os.environ.items()
            if not key.upper().startswith(CLEARED_SETTINGS)
        }
        | (extra_env or {}),
        capture_output=True,
        text=True,
        check=False,
    )


def must_run(*command: str | Path, cwd: Path) -> str:
    result = run(*command, cwd=cwd)
    if result.returncode:
        message = f"{' '.join(map(str, command))}\n{result.stdout}\n{result.stderr}"
        raise RuntimeError(message)
    return result.stdout + result.stderr


def copy_renamed(source: Path, destination: Path) -> None:
    """Copy Python files, renaming app.gcn to its published import name."""
    files = [source] if source.is_file() else sorted(source.rglob("*.py"))
    if not files:
        message = f"No Python files at {source}"
        raise FileNotFoundError(message)
    for file in files:
        relative = Path(file.name) if source.is_file() else file.relative_to(source)
        text = file.read_text()
        text = re.sub(r"\bapp\.gcn\b", "nrf_gcn", text)
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)


def build_wheel(package: Package, work: Path) -> Path:
    project = work / "build" / package.name
    copy_renamed(ROOT / package.source, project / "src" / package.module)
    shutil.copy(ROOT / "packages" / package.name / PYPROJECT, project)
    out = work / "wheels" / package.name
    must_run("uv", "build", "--wheel", "--out-dir", out, project, cwd=work)
    return next(out.glob("*.whl"))


def declared_imports(package: Package) -> set[str]:
    """Import names of the dependencies in the package's pyproject.toml."""
    pyproject = tomllib.loads(
        (ROOT / "packages" / package.name / PYPROJECT).read_text()
    )
    names = (
        re.split(r"[<>=!~\[ ]", requirement, maxsplit=1)[0]
        for requirement in pyproject["project"]["dependencies"]
    )
    return {IMPORT_NAMES.get(name, name).replace("-", "_") for name in names}


def imported_modules(file: Path) -> set[str]:
    """Every module a file imports, including inside functions."""
    modules = set()
    for node in ast.walk(ast.parse(file.read_text())):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


def undeclared_imports(package: Package) -> tuple[set[str], set[str]]:
    """Imports missing from pyproject.toml, and unused declarations.

    An import of the service, or of another assessment, counts as missing even
    inside a function, where importing the module would not reveal it.
    """
    declared = declared_imports(package)
    imported = set()
    for file in (ROOT / package.source).rglob("*.py"):
        for name in imported_modules(file):
            parts = name.split(".")
            if parts[0] != "app":
                imported.add(parts[0])
            elif "/".join(parts[:2]) != package.source:
                imported.add(name)
    imported -= set(sys.stdlib_module_names) | {package.module}
    return imported - declared, declared - imported - LOADED_INDIRECTLY


def check_package(
    package: Package, wheels: dict[str, Path], work: Path, database_url: str | None
) -> list[tuple[str, bool, str]]:
    results = []

    def record(check: str, ok: bool, detail: str) -> None:
        results.append((check, ok, detail.strip()))

    home = work / "env" / package.name
    home.mkdir(parents=True)
    must_run("uv", "venv", "--python", "3.14", ".venv", cwd=home)
    python = home / ".venv" / "bin" / "python"
    install = ("uv", "pip", "install", "--python", python, "-c", work / "locked.txt")
    own_wheels = [wheels[package.name]]
    if package.needs_core:
        own_wheels.append(wheels["nrf-impact-core"])
    must_run(*install, *own_wheels, cwd=home)

    freeze = must_run("uv", "pip", "freeze", "--python", python, cwd=home)
    installed = {re.split(r"[= @]", line)[0].lower() for line in freeze.splitlines()}
    unwanted = installed & SERVICE_ONLY
    record(
        "no service libraries",
        not unwanted,
        f"{len(installed)} distributions; unwanted: {sorted(unwanted) or 'none'}",
    )

    missing, unused = undeclared_imports(package)
    record(
        "dependencies declared",
        not missing and not unused,
        f"undeclared: {sorted(missing) or 'none'}; unused: {sorted(unused) or 'none'}",
    )

    result = run(python, "-I", "-c", IMPORT_EVERY_MODULE, package.module, cwd=home)
    record("imports", result.returncode == 0, result.stdout or result.stderr)

    result = run(python, "-I", "-c", LOAD_DRIVER, cwd=home)
    record("database driver", result.returncode == 0, result.stdout or result.stderr)

    if database_url and package.needs_core:
        result = run(
            python,
            ROOT / "scripts" / "check_package_golden.py",
            package.module,
            database_url,
            cwd=home,
        )
        record("golden outputs", result.returncode == 0, result.stdout + result.stderr)

    must_run(*install, "pytest", cwd=home)
    for test in package.tests:
        source = ROOT / test
        target = home / "tests" / (source.name if source.is_dir() else "")
        copy_renamed(source, target)
    result = run(
        python, "-m", "pytest", "tests", "-q", "--import-mode=importlib", cwd=home
    )
    ok = result.returncode == 0
    lines = (result.stdout + result.stderr).strip().splitlines()
    record("own tests", ok, lines[-1] if ok else "\n".join(lines[-40:]))

    if package.needs_core:
        must_run(
            "uv", "pip", "uninstall", "--python", python, "nrf-impact-core", cwd=home
        )
        result = run(python, "-I", "-c", IMPORT_EVERY_MODULE, package.module, cwd=home)
        record(
            "fails without core",
            "No module named 'nrf_impact_core'" in result.stderr,
            (result.stderr.strip().splitlines() or ["imported without core"])[-1],
        )
    return results


# Each breaks one rule of the import-linter contract: what to append to which
# file, and what import-linter must then report.
CONTRACT_BREAKS = (
    (
        "core imports nutrient",
        f"{CORE_SOURCE}/sql.py",
        "import nrf_nutrient.config",
        "nrf_impact_core is not allowed to import nrf_nutrient",
    ),
    (
        "core imports service",
        f"{CORE_SOURCE}/sql.py",
        "import app.config",
        "nrf_impact_core is not allowed to import app",
    ),
    (
        "nutrient imports GCN",
        f"{NUTRIENT_SOURCE}/config.py",
        "import app.gcn.config",
        "nrf_nutrient is not allowed to import app",
    ),
    (
        "GCN imports nutrient",
        "app/gcn/config.py",
        "import nrf_nutrient.config",
        "app.gcn is not allowed to import nrf_nutrient",
    ),
    (
        "GCN imports service",
        "app/gcn/config.py",
        "import app.config",
        "app.gcn is not allowed to import app.config",
    ),
    (
        "lazy import",
        f"{CORE_SOURCE}/sql.py",
        "def _lazy():\n    from nrf_nutrient import config\n    return config",
        "nrf_impact_core is not allowed to import nrf_nutrient",
    ),
    ("unlisted package", "app/unlisted/__init__.py", "", "unlisted"),
)
UNCHANGED = ("unchanged code", f"{CORE_SOURCE}/sql.py", "")
DYNAMIC_IMPORT = (
    "dynamic import",
    f"{CORE_SOURCE}/sql.py",
    "import importlib\nimportlib.import_module('nrf_nutrient.config')",
)


def contract_result(work: Path, name: str, file: str, line: str) -> tuple[bool, str]:
    """Whether import-linter passes after adding `line` to `file`, and its output."""
    copy = work / "contract" / name.replace(" ", "-")
    for folder in ("app", CORE_SOURCE, NUTRIENT_SOURCE):
        shutil.copytree(
            ROOT / folder, copy / folder, ignore=shutil.ignore_patterns("__pycache__")
        )
    shutil.copy(ROOT / PYPROJECT, copy)
    target = copy / file
    target.parent.mkdir(exist_ok=True)
    with target.open("a") as handle:
        handle.write(f"\n{line}\n")
    linter = Path(sys.executable).parent / "lint-imports"
    # Ahead of the installed packages, which point at the unmodified code.
    sources = [str((copy / s).parent) for s in (CORE_SOURCE, NUTRIENT_SOURCE)]
    result = run(
        linter,
        "--no-cache",
        cwd=copy,
        extra_env={"PYTHONPATH": os.pathsep.join(sources)},
    )
    output = result.stdout + result.stderr
    if "Contracts:" not in output:
        raise RuntimeError(output)
    return result.returncode == 0, output


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--database-url")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="package-isolation-") as directory:
        work = Path(directory).resolve()
        locked = must_run(
            "uv",
            "export",
            "--frozen",
            "--no-hashes",
            "--no-emit-project",
            "--all-groups",
            cwd=ROOT,
        )
        (work / "locked.txt").write_text(
            "\n".join(re.findall(r"^[a-z0-9._-]+==[^\s;]+", locked, re.MULTILINE))
        )
        with ThreadPoolExecutor() as pool:
            built = pool.map(lambda package: build_wheel(package, work), PACKAGES)
            wheels = {
                package.name: wheel
                for package, wheel in zip(PACKAGES, built, strict=True)
            }
            checks = pool.map(
                lambda package: check_package(package, wheels, work, args.database_url),
                PACKAGES,
            )
            breaks = pool.map(
                lambda case: contract_result(work, *case[:3]),
                (*CONTRACT_BREAKS, UNCHANGED, DYNAMIC_IMPORT),
            )
            report = {
                package.name: results
                for package, results in zip(PACKAGES, checks, strict=True)
            }
            *caught, (unchanged_kept, _), (dynamic, _) = breaks
        report["import-linter contract"] = [
            (
                "unchanged code",
                unchanged_kept,
                "kept" if unchanged_kept else "already broken",
            )
        ]
        for (name, _, _, expected), (kept, output) in zip(
            CONTRACT_BREAKS, caught, strict=True
        ):
            ok = not kept and expected in output
            report["import-linter contract"].append(
                (name, ok, "caught" if ok else f"expected {expected!r}\n{output}")
            )

    failed = False
    for name, results in report.items():
        print(f"\n{name}")
        for check, ok, detail in results:
            failed |= not ok
            print(f"  {'PASS' if ok else 'FAIL'}  {check}: {detail}")
    print(
        "\nKnown limit: import-linter "
        f"{'does not see' if dynamic else 'sees'} importlib.import_module calls"
    )
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
