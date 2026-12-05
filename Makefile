# The whole pipeline in Docker (needs Docker with Compose v2):
#   make run          build, start Kafka, replay the stream and score it; logs stay on screen, Ctrl+C stops everything
#   make summary      report on ./output and check that every stream record has exactly one result
#   make inject-bad   while `make run` is going, send a few deliberately broken messages into the pipeline
#   make down         stop everything and delete the Kafka data
#
# Without Docker:
#   make run-local    score data/stream_sessions.csv in this Python environment, no Kafka
#
# Development:
#   make setup | train | test
#
# Written for Linux and macOS; on Windows run it from Git Bash.

ifeq ($(OS),Windows_NT)
  PYTHON ?= python
  VENV_PY := .venv/Scripts/python
else
  PYTHON ?= python3
  VENV_PY := .venv/bin/python
endif

# The containers write ./output as the user who runs make.
export LOCAL_UID := $(shell id -u 2>/dev/null)
export LOCAL_GID := $(shell id -g 2>/dev/null)

HAS_DOCKER := $(shell docker info >/dev/null 2>&1 && echo yes)

RUN_STAMP := .venv/.requirements-installed
DEV_STAMP := .venv/.dev-requirements-installed

.PHONY: setup train test run-local summary summary-local run down inject-bad docker-check

# ---- Docker pipeline ---------------------------------------------------------------------------------------

docker-check:
	@docker compose version >/dev/null 2>&1 || { echo "Docker with Compose v2 was not found. Install Docker, or use 'make run-local' (no Docker needed)."; exit 1; }
	@docker info >/dev/null 2>&1 || { echo "The Docker daemon is not running. Start Docker (Docker Desktop on Windows and macOS) and try again, or use 'make run-local'."; exit 1; }

run: docker-check
	docker compose down -v --remove-orphans
	rm -f output/scored.jsonl output/dead_letter.jsonl
	docker compose up --build

down: docker-check
	docker compose down -v --remove-orphans

inject-bad: docker-check
	docker compose run --rm --no-deps producer python -m src.producer --inject-bad

# Runs in the container when Docker is available (no Python needed on the host), otherwise in the local environment.
ifeq ($(HAS_DOCKER),yes)
summary:
	docker compose run --rm --no-deps scorer python -m src.summary
else
summary: summary-local
endif

# ---- Local environment ---------------------------------------------------------------------------------------

$(RUN_STAMP): requirements.txt
	@$(PYTHON) -c "import sys; sys.exit(0 if sys.version_info[:2] == (3, 12) else 1)" || { echo "The local environment needs Python 3.12 (found: $$($(PYTHON) --version 2>&1)). Use 'make run' (Docker), or install Python 3.12 and run: make run-local PYTHON=python3.12"; exit 1; }
	$(PYTHON) -m venv .venv || { rm -rf .venv; echo "Could not create a virtual environment. On Debian or Ubuntu install it with: sudo apt install python3.12-venv"; exit 1; }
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

summary-local: $(RUN_STAMP)
	$(VENV_PY) -m src.summary
