# Targets:
#   make run-local   score data/stream_sessions.csv without Kafka, then check the result
#   make summary     report on output/ and check that every stream record has exactly one result
#   make train       retrain the model and rewrite models/
#   make test        run the unit tests
#   make setup       create .venv and install the pinned dependencies (the other targets do this on demand)
#
# Written for Linux and macOS; on Windows run it from Git Bash.

ifeq ($(OS),Windows_NT)
  PYTHON ?= python
  VENV_PY := .venv/Scripts/python
else
  PYTHON ?= python3
  VENV_PY := .venv/bin/python
endif

RUN_STAMP := .venv/.requirements-installed
DEV_STAMP := .venv/.dev-requirements-installed

.PHONY: setup train test run-local summary

$(RUN_STAMP): requirements.txt
	$(PYTHON) -m venv .venv
	$(VENV_PY) -m pip install -r requirements.txt
	$(VENV_PY) -c "open('$(RUN_STAMP)', 'w').close()"

$(DEV_STAMP): requirements-dev.txt $(RUN_STAMP)
	$(VENV_PY) -m pip install -r requirements-dev.txt
	$(VENV_PY) -c "open('$(DEV_STAMP)', 'w').close()"

setup: $(DEV_STAMP)

train: $(RUN_STAMP)
	$(VENV_PY) -m src.train

test: $(DEV_STAMP)
	$(VENV_PY) -m pytest -q

run-local: $(RUN_STAMP)
	$(VENV_PY) -m src.run_local

summary: $(RUN_STAMP)
	$(VENV_PY) -m src.summary
