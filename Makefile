.PHONY: test lint

test:
	uv run --group dev pytest -q Test

PYLINT_OPTS = -d C0301,R0914,R0915,

lint:
	uv run --group dev pylint $(PYLINT_OPTS) tsdb.py
#	uv run --group dev pylint --disable=line-too-long *.py Test/*.py
