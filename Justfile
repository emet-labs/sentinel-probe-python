# Tasks for this published mirror of the Sentinel Python Probe SDK (#160, ADR-0032).
#
# Run inside the Devbox shell: `devbox install` once, then `devbox shell`. The
# interpreter is pinned by this repository's devbox.json (the source repository pins
# the same Python 3.13 in its own devbox.json). These recipes reuse the
# canonical gate names of Sentinel's source repository, scoped to this one language.
# The generated proto types under gen/ are committed here; tests resolve them via
# tests/conftest.py putting gen/ on sys.path.

build: _deps
    .venv/bin/python -m compileall src gen

test: _deps
    .venv/bin/python -m pytest

lint: _deps
    .venv/bin/python -m ruff check src tests

fmt-check: _deps
    .venv/bin/python -m ruff format --check src tests

# The virtualenv holding the SDK (editable) and its dev dependencies: pytest,
# hypothesis, ruff. Reused across gates; created on first run.
[private]
_deps:
    python3 -m venv .venv
    .venv/bin/python -m pip install --quiet --disable-pip-version-check --editable ".[dev]"
