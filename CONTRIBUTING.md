# Contributing to Empadra

## Development setup

```bash
git clone https://github.com/empadra/empadra-platform
cd empadra-platform
pip install -e ".[dev,analytics,graphql]"
pre-commit install
```

## Running tests

```bash
pytest tests/unit/ -v --cov
pytest tests/integration/ -v   # requires Docker services
```

## Code style

- Python 3.12+, type hints required on all public functions
- `ruff` for linting, `black` for formatting, `mypy --strict` for types
- Run `make lint` before opening a PR

## Branch model

- `main` — protected, requires CI green + review
- `staging` — integration branch
- Feature branches: `feat/<ticket>-<short-description>`

## Commit convention

```
feat(historian): add compressed chunk support for TimescaleDB
fix(gateway): guard NaN values from OPC-UA before Kafka publish
docs: update deployment guide for Coolify
```
