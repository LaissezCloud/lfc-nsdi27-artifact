SHELL := /bin/bash

PROJ_DIR := $(CURDIR)
export PROJ_DIR

NUM_CLIENTS := 1
APP_NAME := ""
TARGET_APP := ""

SCHEDULER ?= lfc
PROFILE ?= $(SCHEDULER)
# Spot discount for preemptible (non-priority) tenants under fcfs-preempt;
# 1.0 = everyone pays the cluster's list price. Passed explicitly to compose in
# the `up` recipe so it does not rely on make's command-line export rules.
NON_PREEMPT_PRICE_FACTOR ?= 1.0
# Operator floor rent for cloud-madcim; empty keeps its built-in 0.5, the spot
# price; keep it consistent with NON_PREEMPT_PRICE_FACTOR above. Forwarded
# explicitly, as above.
MADCIM_FLOOR_RATE ?=

CLIENT_SCRIPT := ./apps/client-econagent/scripts/run_agents.py

# The market (lfc) is part of the system in ../laissezcloud; the FCFS baseline is here.
ifeq ($(SCHEDULER),lfc)
SCHEDULER_DIR := ../laissezcloud/apps/lfc-scheduler
else
SCHEDULER_DIR := apps/$(SCHEDULER)-scheduler
endif
export SCHEDULER_DIR

# --- Per-run isolation (LC_RUN_ID) -----------------------------------------
# When a unit sets these, every compose identity + host port is namespaced so
# two units can share one Docker host. When unset, the defaults in compose.yaml
# (project=laissezcloud, net=lcnet, fixed ports) are used.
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
# are the image tags; unset -> the plain tags. `?=` keeps a value already
# exported in the environment.
LC_EXCHANGE_IMAGE ?=
LC_CLOUD_MADCIM_IMAGE ?=
LC_ECONAGENT_IMAGE_PREFIX ?=
LC_ECONAGENT_IMAGE_MAP ?=
LC_DASHBOARD_IMAGE ?=
LC_REGISTRY_MODE ?= 0
export LC_COMPOSE_PROJECT LC_NET_NAME LC_OUTPUT_DIR LC_CLUSTER_JSON
export LC_EXCHANGE_HOST_PORT LC_OTLP_HOST_PORT LC_OTEL_GRPC_HOST_PORT
export LC_JAEG_UI_HOST_PORT LC_PROM_HOST_PORT LC_DASHBOARD_HOST_PORT LC_RUN_ID LC_RUN_ARCHIVE_DIR
export LC_CLIENT_STATE_DIR LC_CLIENT_NET LC_CLIENT_NAME_PREFIX
export LC_EXCHANGE_IMAGE LC_CLOUD_MADCIM_IMAGE LC_ECONAGENT_IMAGE_PREFIX LC_ECONAGENT_IMAGE_MAP LC_DASHBOARD_IMAGE LC_REGISTRY_MODE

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

# [artifact] LC_COMPOSE_FILE (set by run_evals.py --no-host-ports): a copy of
# deploy/compose.yaml without published host ports; paths stay relative to deploy/.
LC_COMPOSE_FILE ?=
ifneq ($(LC_COMPOSE_FILE),)
COMPOSE_FILE_FLAGS := -f $(LC_COMPOSE_FILE) --project-directory $(CURDIR)/deploy
else
COMPOSE_FILE_FLAGS := -f deploy/compose.yaml
endif
COMPOSE := docker compose $(COMPOSE_FILE_FLAGS) $(COMPOSE_PROJECT_FLAG)
ifeq ($(LC_REGISTRY_MODE),1)
COMPOSE_UP_FLAGS := --no-build
endif

.PHONY: net up down logs ps clients-up clients-down build clean

net:
	@SCHEDULER=$(SCHEDULER) ./deploy/lcnet.create.sh $(LCNET_NAME)

build:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) build

up: net
	@set -e; mkdir -p "$${LC_OUTPUT_DIR:-output}"; if [ -z "$${LC_RUN_ID:-}" ]; then export LC_RUN_ID=$$(python3 deploy/create_run_manifest.py "$${LC_OUTPUT_DIR:-output}"); else python3 deploy/create_run_manifest.py "$${LC_OUTPUT_DIR:-output}" "$${LC_RUN_ID}" >/dev/null; fi; SCHEDULER=$(SCHEDULER) PREEMPT_FILE=$(PREEMPT_FILE) NON_PREEMPT_PRICE_FACTOR=$(NON_PREEMPT_PRICE_FACTOR) MADCIM_FLOOR_RATE=$(MADCIM_FLOOR_RATE) $(COMPOSE) --profile $(PROFILE) up -d $(COMPOSE_UP_FLAGS)

down:
	@SCHEDULER=$(SCHEDULER) $(COMPOSE) --profile $(PROFILE) down -v --remove-orphans
	@python3 deploy/close_run_manifest.py "$${LC_OUTPUT_DIR:-output}" 2>/dev/null || true
	@# remove this unit's namespaced bridge (never the shared `lcnet`)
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
