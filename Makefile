# The subscription hub. make <goal> [TARGET=<target>] [PROFILE=<Databricks CLI profile>]
#
#   make preflight TARGET=<t>   read-only checks of the workspace and the source table (a job; read its run output)
#   make setup     TARGET=<t>   the first deploy into a workspace: registry, App, hubs; then the same as deploy
#   make deploy    TARGET=<t>   validate, deploy, init the registry (idempotent), start the App and the hubs
#   make stop      TARGET=<t>   stop the hubs and the App (stops billing)
#   make validate  TARGET=<t>   bundle validate
#   make registry  TARGET=<t>   the registry init job alone; it prints the admin GRANTs for the subscribers group
#
#   make test | lint            unit tests (local Spark, a throwaway PostgreSQL) and the Java tests | ruff + terraform fmt
#   make python-client          regenerate the Python example's API client from docs/api/openapi.json
#
# The owner's dev sandbox (TARGET=dev; infra/azure): make up (Terraform plan -> you confirm -> apply, then make uc),
# make demo (the hub plus the HL7 feed, its pipelines, and the dashboards), make clear-data, make stop.
#
# Identity: the Databricks CLI's default profile, or PROFILE=<name>. The subscriber examples run from the repo root:
#   uv run python examples/subscribers/python/subscriber.py [--e2e]
#   java -jar examples/subscribers/java/target/hl7-subscriber.jar [--e2e]

TARGET ?= dev
DBX    := databricks
BUNDLE := $(DBX) bundle -t $(TARGET)
DBXT   := $(DBX) -t $(TARGET)  # a plain CLI command against the target's workspace (its host and profile)
TF     := terraform -chdir=infra/azure

ifdef PROFILE
export DATABRICKS_CONFIG_PROFILE := $(PROFILE)
endif

# dev only: the workspace, catalog, and namespace come from Terraform outputs (they change when the sandbox is
# rebuilt). Nothing is exported for any other target, so a target's block in databricks.yml is its whole environment.
ifeq ($(TARGET),dev)
tf_out = $(shell $(TF) output -raw $(1) 2>/dev/null)
export DATABRICKS_HOST         ?= $(call tf_out,workspace_url)
export DATABRICKS_AUTH_TYPE    ?= azure-cli
export BUNDLE_VAR_catalog      ?= $(call tf_out,catalog)
export BUNDLE_VAR_eh_namespace ?= $(call tf_out,eh_namespace)
endif

HUBS       := subscription_hub subscription_hub_deferred
DEMO_PIPES := hl7_bronze hl7_silver lakehouse epic_json
GENERATORS := hl7_generator epic_json_generator
summary     = $$($(BUNDLE) summary -o json | python3 -c "import sys,json;print(json.load(sys.stdin)['resources']['$(1)']['$(2)']['$(3)'])")
active_runs = $(DBXT) jobs list-runs --job-id $$id --active-only -o json | python3 -c 'import sys,json;print(len(json.load(sys.stdin) or []))'
app_url     = $$($(DBXT) apps get $(call summary,apps,subscription_api,name) -o json | python3 -c 'import sys,json;print(json.load(sys.stdin)["url"])')

.PHONY: help install validate deploy setup preflight registry stop examples demo clear-data up uc guard-dev test lint python-client

help:
	@sed -n '2,20p' $(MAKEFILE_LIST) | sed 's/^# \{0,1\}//'

install:
	uv sync

validate:
	$(BUNDLE) validate

# Every deploy: the registry init job runs as the deployer (the registry's owner) and is idempotent; continuous
# pipelines start on `run` if stopped (running ones are left alone).
deploy:
	$(BUNDLE) validate
	$(BUNDLE) deploy
	$(BUNDLE) run registry_init
	@$(BUNDLE) run subscription_api >/dev/null && echo "started subscription_api"
	@for p in $(HUBS); do $(BUNDLE) run --no-wait $$p >/dev/null 2>&1 && echo "started $$p" || echo "running $$p"; done
	@printf 'subscription API: %s (the guide: /docs)\n' "$(app_url)"

# The first deploy into a workspace: the first pass creates the Lakebase project and the App (and its service
# principal); the second settles whatever depended on them. Then the usual deploy.
setup:
	$(BUNDLE) validate
	-$(BUNDLE) deploy
	$(BUNDLE) deploy
	@$(MAKE) --no-print-directory deploy TARGET=$(TARGET)

preflight:
	$(BUNDLE) run preflight

registry:
	$(BUNDLE) run registry_init

stop:
	@for p in $(HUBS); do $(DBXT) pipelines stop $(call summary,pipelines,$$p,id) >/dev/null && echo "stopped $$p"; done
	@$(DBXT) apps stop $(call summary,apps,subscription_api,name) >/dev/null 2>&1 && echo "stopped subscription_api" || true
ifeq ($(TARGET),dev)
	@for j in $(GENERATORS); do id=$(call summary,jobs,$$j,id); $(DBXT) jobs cancel-all-runs --job-id $$id >/dev/null; \
	  while [ "$$($(active_runs))" != "0" ]; do sleep 5; done; echo "stopped $$j"; done
	@for p in $(DEMO_PIPES); do $(DBXT) pipelines stop $(call summary,pipelines,$$p,id) >/dev/null && echo "stopped $$p"; done
endif

test:
	uv run pytest
	mvn -q -f examples/subscribers/java/pom.xml test

lint:
	uv run ruff check src tests infra examples/subscribers/python examples/benchmarks
	uv run ruff format --check src tests infra examples/subscribers/python examples/benchmarks
	terraform fmt -check -recursive infra

# The Python example's API client, generated from docs/api/openapi.json (it also regenerates itself when the contract changes).
python-client:
	@rm -rf examples/subscribers/python/generated && uv run python -c 'import sys; sys.path.insert(0, "examples/subscribers/python"); import build; build.ensure()' && echo "generated examples/subscribers/python/generated/hl7_subscriptions_client from docs/api/openapi.json"

# -- The owner's dev sandbox ------------------------------------------------------------------------------------------
guard-dev:
	@test "$(TARGET)" = dev || { echo "error: this goal is for the owner's dev sandbox (TARGET=dev)"; exit 2; }

# The example apps' settings (examples/subscribers/apps/<app>.properties, gitignored) from Terraform's subscriber_apps.
examples: guard-dev
	@uv run python infra/registry.py --target dev --examples

# The platform plus the HL7 demo: every pipeline, both feeds, the dashboards' URLs.
demo: guard-dev deploy examples
	@for p in $(DEMO_PIPES); do $(BUNDLE) run --no-wait $$p >/dev/null 2>&1 && echo "started $$p" || echo "running $$p"; done
	@for j in $(GENERATORS); do id=$(call summary,jobs,$$j,id); \
	  if [ "$$($(active_runs))" = "0" ]; then $(BUNDLE) run --no-wait $$j >/dev/null && echo "started $$j"; else echo "running $$j"; fi; done
	@$(BUNDLE) summary -o json | python3 -c "import sys,json; d=json.load(sys.stdin)['resources']['dashboards']; \
	  print('latency dashboard:       ' + d['hl7_latency']['url']); print('subscriptions dashboard: ' + d['hl7_subscriptions']['url'])"

# A full refresh of the mirror empties the Delta tables the dashboard reads and restarts them at the live edge.
clear-data: guard-dev
	@$(DBXT) pipelines stop $(call summary,pipelines,lakehouse,id) >/dev/null
	@$(BUNDLE) run --no-wait --full-refresh-all lakehouse >/dev/null && echo "cleared; tables refill within ~2 minutes"

# Azure (Terraform): the plan is applied only after you confirm it (never auto-approved); then Unity Catalog.
up: guard-dev
	@test -f infra/azure/terraform.tfvars || { echo "error: cp infra/azure/terraform.tfvars.example infra/azure/terraform.tfvars"; exit 2; }
	@$(TF) init -input=false >/dev/null
	@$(TF) plan -input=false -out=tfplan
	@read -p "Apply this plan? [y/N] " ok && [ "$$ok" = y ] || { echo "not applied"; rm -f infra/azure/tfplan; exit 1; }
	@$(TF) apply -input=false tfplan && rm -f infra/azure/tfplan
	@$(MAKE) --no-print-directory uc

uc: guard-dev
	@DBX="$(DBX)" infra/uc.sh
