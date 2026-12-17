SHELL := /bin/bash

PROJ_DIR := $(CURDIR)
export PROJ_DIR

NUM_CLIENTS := 1
APP_NAME := ""
TARGET_APP := ""

SCHEDULER ?= lfc
PROFILE ?= $(SCHEDULER)

CLIENT_SCRIPT := ./apps/client-econagent/scripts/run_agents.py

# --- Per-run isolation (LC_RUN_ID) -----------------------------------------
# When a unit sets these, every compose identity + host port is namespaced so
# two units can share one Docker host. When unset, the defaults in compose.yaml
# (project=laissezcloud, net=lcnet, fixed ports) are used -> legacy behaviour.
# They are consumed by deploy/compose.yaml as environment defaults, and by the
# client scripts (LC_CLIENT_STATE_DIR / LC_CLIENT_NET / LC_CLIENT_NAME_PREFIX).
# Exported here so recipe shells and child `docker compose` / python inherit them.
LC_COMPOSE_PROJECT ?=
LC_NET_NAME ?=
LC_OUTPUT_DIR ?=
LC_CLUSTER_JSON ?=
LC_EXCHANGE_HOST_PORT ?=
LC_OTLP_HOST_PORT ?=
LC_OTEL_GRPC_HOST_PORT ?=
LC_JAEG_UI_HOST_PORT ?=
LC_PROM_HOST_PORT ?=
LC_DASHBOARD_HOST_PORT ?=
LC_RUN_ID ?=
LC_RUN_ARCHIVE_DIR ?=
LC_CLIENT_STATE_DIR ?=
LC_CLIENT_NET ?=
LC_CLIENT_NAME_PREFIX ?=
# --- Content-addressed image identity (lcimage) -----------------------------
# When set (by run_evals.py for an isolated run over a staged snapshot), these
# replace the node-global mutable tags so concurrent units from DIFFERENT
# candidates can never alias one image. Unset -> legacy tags, byte-for-byte.
# NOTE: `?=` (not `:=`) so a value already exported in the environment by
# run_evals.py is honoured rather than blanked out before the export.
LC_EXCHANGE_IMAGE ?=
LC_CLOUD_MADCIM_IMAGE ?=
LC_COLLECTOR_CONFIG ?=
LC_ECONAGENT_IMAGE_PREFIX ?=
export LC_COMPOSE_PROJECT LC_NET_NAME LC_OUTPUT_DIR LC_CLUSTER_JSON
export LC_EXCHANGE_HOST_PORT LC_OTLP_HOST_PORT LC_OTEL_GRPC_HOST_PORT
export LC_JAEG_UI_HOST_PORT LC_PROM_HOST_PORT LC_DASHBOARD_HOST_PORT LC_RUN_ID LC_RUN_ARCHIVE_DIR
export LC_CLIENT_STATE_DIR LC_CLIENT_NET LC_CLIENT_NAME_PREFIX
export LC_EXCHANGE_IMAGE LC_CLOUD_MADCIM_IMAGE LC_ECONAGENT_IMAGE_PREFIX LC_COLLECTOR_CONFIG

# Compose project: honour LC_COMPOSE_PROJECT, else the file's `name:` (laissezcloud).
ifneq ($(LC_COMPOSE_PROJECT),)
COMPOSE_PROJECT_FLAG := --project-name $(LC_COMPOSE_PROJECT)
else
COMPOSE_PROJECT_FLAG :=
endif
# Network to (idempotently) create for `make net`.
LCNET_NAME := $(LC_NET_NAME)
ifeq ($(LCNET_NAME),)
LCNET_NAME := lcnet
endif

COMPOSE := docker compose -f deploy/compose.yaml $(COMPOSE_PROJECT_FLAG)

.PHONY: net up down logs ps clients-up clients-down build clean

net:
	@SCHEDULER=$(SCHEDULER) ./deploy/lcnet.create.sh $(LCNET_NAME)

build:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) build

up: net
	@set -e; mkdir -p "$${LC_OUTPUT_DIR:-output}"; if [ -z "$${LC_RUN_ID:-}" ]; then export LC_RUN_ID=$$(python3 deploy/create_run_manifest.py "$${LC_OUTPUT_DIR:-output}"); else python3 deploy/create_run_manifest.py "$${LC_OUTPUT_DIR:-output}" "$${LC_RUN_ID}" >/dev/null; fi; SCHEDULER=$(SCHEDULER) PREEMPT_FILE=$(PREEMPT_FILE) $(COMPOSE) --profile $(PROFILE) up -d

down:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) down -v --remove-orphans
	@python3 deploy/close_run_manifest.py "$${LC_OUTPUT_DIR:-output}" 2>/dev/null || true
	@# remove this unit's namespaced bridge (never the shared legacy `lcnet`)
ifeq ($(LCNET_NAME),lcnet)
	@true
else
	docker network rm "$(LCNET_NAME)" 2>/dev/null || true
endif

clients-build:
	$(CLIENT_SCRIPT) build ${NUM_CLIENTS} ${APP_NAME} "" ${TARGET_APP}

clients-up:
	$(CLIENT_SCRIPT) up ${NUM_CLIENTS} ${APP_NAME} "" ${TARGET_APP}

clients-down:
	-$(CLIENT_SCRIPT) down 0 ${APP_NAME} "" ${TARGET_APP}

ps:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) ps

logs:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) logs -f

log-dump:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) logs

clean: down
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) down -v --remove-orphans 2>/dev/null || true
	docker network rm "$(LCNET_NAME)" 2>/dev/null || true
