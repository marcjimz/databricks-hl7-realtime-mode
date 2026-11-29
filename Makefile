# HL7 on Spark Real-Time Mode.
#
#   make install          local Python env (uv)
#   make test | lint      unit tests (local Spark) | ruff + terraform fmt
#
#   make up               build or rebuild Azure (Terraform plan -> you confirm -> apply), then make uc + registry
#   make uc               create or repair the Unity Catalog catalog and credentials (idempotent)
#   make registry         create or repair the Lakebase subscription registry and its hubs (idempotent); apps register
#                         themselves through the API, so it prints the admin GRANTs for the subscribers group instead
#   make fabric-up        our own Fabric capacity for the live Power BI dashboard (plan -> you confirm -> apply; it bills)
#   make fabric-pause     stop its billing (fabric-resume to start again, fabric-down to destroy it)
#   make powerbi          the dashboard's views, its read-only SP's grants, and the Power BI model + report (idempotent)
#
#   make demo dev         deploy, start every pipeline, both feeds, and the Subscription API; print the URLs
#   make clear-data dev   empty the Delta tables and refill from live data (~2 min; RTM keeps running)
#   make stop dev         stop the feeds, every pipeline, and the Subscription API (stops Databricks billing)
#
#   make hub dev HUB=<name>        deploy and start a team's own subscription hub (hub/; terraform var subscriber_hubs)
#   make hub-stop dev HUB=<name>   stop it
#
#   make subscriptions TARGET=<env>       the subscription layer alone, into a workspace that has its own data, no
#                                         Terraform (subscriptions/; your environment: subscriptions/targets/<env>.yml):
#                                         registry, deploy, start the Subscription API, its role, start the hub; then it
#                                         prints the admin GRANTs (the subscribers group) for you to run once
#   make subscriptions-stop TARGET=<env>  stop its hub pipeline and its Subscription API
#
# The subscriber examples run on their own, from the repo root:
#   uv run python examples/subscribers/python/subscriber.py [--e2e]   (Python; make python-client regenerates its API client)
#   java -jar examples/subscribers/java/target/hl7-subscriber.jar [--e2e]   (Java; its workspace E2E job is its own bundle)
#
# Your environment lives in infra/azure/terraform.tfvars (gitignored). Auth is the Azure CLI (`az login`) against the
# workspace in Terraform's outputs, so a rebuilt workspace needs no login or config.

ENVS   := dev
TARGET := $(filter $(ENVS),$(MAKECMDGOALS))
DBX    := databricks
BUNDLE := $(DBX) bundle
TF     := terraform -chdir=infra/azure
FAB    := terraform -chdir=infra/fabric

# Workspace, catalog, and namespace come from Terraform outputs (they change when the sandbox is rebuilt).
tf_out = $(shell $(TF) output -raw $(1) 2>/dev/null)
export DATABRICKS_HOST         ?= $(call tf_out,workspace_url)
export DATABRICKS_AUTH_TYPE    ?= azure-cli
export BUNDLE_VAR_catalog      ?= $(call tf_out,catalog)
export BUNDLE_VAR_eh_namespace ?= $(call tf_out,eh_namespace)

# edp_shared, the platform's subscription hub: realtime (hub/resources/subscription_hub.yml) and every app's deferred rules.
HUBS       := subscription_hub subscription_hub_deferred
PIPELINES  := hl7_bronze hl7_silver lakehouse epic_json $(HUBS)
GENERATORS := hl7_generator epic_json_generator
# A team hub (make hub HUB=<name>): its service principal, from terraform output subscriber_hubs.
hub_principal = $(if $(HUB),$(shell $(TF) output -json subscriber_hubs 2>/dev/null | python3 -c 'import sys,json;print(json.load(sys.stdin).get("$(HUB)",{}).get("application_id",""))' 2>/dev/null))
active_runs = $(DBX) jobs list-runs --job-id $$id --active-only -o json | python3 -c 'import sys,json;print(len(json.load(sys.stdin) or []))'
resource_id = $$($(BUNDLE) summary -t $(TARGET) -o json | python3 -c "import sys,json;print(json.load(sys.stdin)['resources']['$(1)']['$(2)']['id'])")

.PHONY: help install test lint python-client up uc registry fabric-up fabric-pause fabric-resume fabric-down powerbi \
	demo clear-data stop hub hub-stop subscriptions subscriptions-stop guard-target guard-hub guard-subscriptions $(ENVS)

help:
	@sed -n '3,30p' $(MAKEFILE_LIST) | sed 's/^# \{0,1\}//'

guard-target:
	@test -n "$(TARGET)" || { echo "error: name the environment, e.g. 'make demo dev' (one of: $(ENVS))"; exit 2; }

guard-hub:
	@test -n "$(HUB)" || { echo "error: name the hub, e.g. 'make hub dev HUB=lab_team' (a key of subscriber_hubs)"; exit 2; }
	@test -n "$(hub_principal)" || { echo "error: hub $(HUB) isn't in terraform output subscriber_hubs (add it, then make up)"; exit 2; }

install:
	uv sync

test:
	uv run pytest
	mvn -q -f examples/subscribers/java/pom.xml test

lint:
	uv run ruff check src tests infra subscriptions examples/subscribers/python examples/benchmarks
	uv run ruff format --check src tests infra subscriptions examples/subscribers/python examples/benchmarks
	terraform fmt -check -recursive infra

# The plan is applied only after you confirm it (never auto-approved).
up:
	@test -f infra/azure/terraform.tfvars || { echo "error: cp infra/azure/terraform.tfvars.example infra/azure/terraform.tfvars"; exit 2; }
	@$(TF) init -input=false >/dev/null
	@$(TF) plan -input=false -out=tfplan
	@read -p "Apply this plan? [y/N] " ok && [ "$$ok" = y ] || { echo "not applied"; rm -f infra/azure/tfplan; exit 1; }
	@$(TF) apply -input=false tfplan && rm -f infra/azure/tfplan
	@$(MAKE) --no-print-directory uc registry

# The Python example's API client, generated from docs/api/openapi.json (it also regenerates itself when the contract changes).
python-client:
	@rm -rf examples/subscribers/python/generated && uv run python -c 'import sys; sys.path.insert(0, "examples/subscribers/python"); import build; build.ensure()' && echo "generated examples/subscribers/python/generated/hl7_subscriptions_client from docs/api/openapi.json"

uc:
	@DBX="$(DBX)" infra/uc.sh

registry:
	@uv run python infra/registry.py

# The live Power BI dashboard's Fabric capacity (infra/fabric, its own tenant and subscription). It bills while Active.
fabric_capacity = https://management.azure.com$$($(FAB) output -raw capacity_id)/$(1)?api-version=2023-11-01
fabric-up:
	@test -f infra/fabric/terraform.tfvars || { echo "error: cp infra/fabric/terraform.tfvars.example infra/fabric/terraform.tfvars"; exit 2; }
	@$(FAB) init -input=false >/dev/null
	@$(FAB) plan -input=false -out=tfplan
	@read -p "Apply this plan? [y/N] " ok && [ "$$ok" = y ] || { echo "not applied"; rm -f infra/fabric/tfplan; exit 1; }
	@$(FAB) apply -input=false tfplan && rm -f infra/fabric/tfplan

fabric-pause:
	@az rest --method post --url "$(call fabric_capacity,suspend)" 2>/dev/null && echo "paused Fabric capacity (no Fabric billing)"

fabric-resume:
	@az rest --method post --url "$(call fabric_capacity,resume)" 2>/dev/null && echo "resumed Fabric capacity (billing)"

# Terraform asks you to confirm the destroy.
fabric-down:
	@$(FAB) destroy -input=false

powerbi:
	@uv run python infra/powerbi.py

# Continuous pipelines start on deploy; `run` starts any that are stopped (running ones are left alone). The registry
# is brought up to date first, so a hub starting new code finds its tables; once more at the end for the API's grants.
demo: guard-target
	@HL7_API_APP=hl7-subscriptions-$(TARGET) uv run python infra/registry.py | grep -v '^ok'
	$(BUNDLE) deploy -t $(TARGET)
	@for p in $(PIPELINES); do $(BUNDLE) run -t $(TARGET) --no-wait $$p >/dev/null 2>&1 && echo "started $$p" || echo "running $$p"; done
	@for j in $(GENERATORS); do id=$(call resource_id,jobs,$$j); \
	  if [ "$$($(active_runs))" = "0" ]; then $(BUNDLE) run -t $(TARGET) --no-wait $$j >/dev/null && echo "started $$j"; else echo "running $$j"; fi; done
	@$(BUNDLE) run -t $(TARGET) subscription_api >/dev/null && echo "started subscription_api"
	@HL7_API_APP=hl7-subscriptions-$(TARGET) uv run python infra/registry.py | grep -v '^ok'
	@$(BUNDLE) summary -t $(TARGET) -o json | python3 -c "import sys,json; d=json.load(sys.stdin)['resources']['dashboards']; \
	  print('workspace:               $(DATABRICKS_HOST)'); print('latency dashboard:       ' + d['hl7_latency']['url']); \
	  print('subscriptions dashboard: ' + d['hl7_subscriptions']['url'])"
	@printf 'subscription API:        %s (contract: /docs)\n' "$$($(DBX) apps get hl7-subscriptions-$(TARGET) -o json | python3 -c 'import sys,json;print(json.load(sys.stdin)["url"])')"

# A full refresh of the mirror empties the Delta tables the dashboard reads and restarts them at the live edge.
clear-data: guard-target
	@$(DBX) pipelines stop $(call resource_id,pipelines,lakehouse) >/dev/null
	@$(BUNDLE) run -t $(TARGET) --no-wait --full-refresh-all lakehouse >/dev/null && echo "cleared; tables refill within ~2 minutes"

# Waits for the feeds to stop, so a following `make demo` doesn't queue behind them.
stop: guard-target
	@for j in $(GENERATORS); do id=$(call resource_id,jobs,$$j); $(DBX) jobs cancel-all-runs --job-id $$id >/dev/null; \
	  while [ "$$($(active_runs))" != "0" ]; do sleep 5; done; \
	  echo "stopped $$j"; done
	@for p in $(PIPELINES); do $(DBX) pipelines stop $(call resource_id,pipelines,$$p) >/dev/null && echo "stopped $$p"; done
	@$(DBX) apps stop hl7-subscriptions-$(TARGET) >/dev/null 2>&1 && echo "stopped subscription_api" || true

# A team's own subscription hub (hub/, the same pipeline as edp_shared), run as its service principal: deploy it before
# its apps register rules. The bundle's local cache is per target, not per hub, so it's cleared first (another hub's
# state there would make the deploy rename that hub's pipeline into this one); the hub's state lives in the workspace.
HUB_BUNDLE = cd hub && BUNDLE_VAR_subscription_hub=$(HUB) BUNDLE_VAR_hub_principal=$(hub_principal) $(BUNDLE)
hub_pipeline = $(DBX) pipelines list-pipelines --filter "name LIKE 'hl7rt-$(TARGET)-hub-$(HUB)'" -o json | \
	python3 -c 'import sys,json;print(next(p["pipeline_id"] for p in json.load(sys.stdin) if p["name"] == "hl7rt-$(TARGET)-hub-$(HUB)"))'
hub: guard-target guard-hub
	@rm -rf hub/.databricks/bundle/$(TARGET)
	$(HUB_BUNDLE) deploy -t $(TARGET)
	@$(HUB_BUNDLE) run -t $(TARGET) --no-wait subscription_hub >/dev/null 2>&1 && echo "started hub $(HUB)" || echo "running hub $(HUB)"

hub-stop: guard-target guard-hub
	@$(DBX) pipelines stop $$($(hub_pipeline)) >/dev/null && echo "stopped hub $(HUB)"

# The subscription layer alone (subscriptions/: the Subscription API and edp_shared over your own Delta tables), no
# Terraform: its target file subscriptions/targets/<env>.yml is the whole environment, for the registry and the bundle
# alike. What this Makefile exports for dev is dropped first: the host and auth, and every BUNDLE_VAR_*, which would win
# over the target's variables (BUNDLE_VAR_catalog over its catalog). From a Git folder in the workspace, the notebook
# subscriptions/setup.py runs the same steps. Commands run in subscriptions/ with -t, so they use the target's workspace.
SUBS_ENV = unset DATABRICKS_HOST DATABRICKS_AUTH_TYPE $$(env | sed -n 's/^\(BUNDLE_VAR_[A-Za-z0-9_]*\)=.*/\1/p');
subs_resource = $$($(BUNDLE) summary -t $(TARGET) -o json | python3 -c "import sys,json;print(json.load(sys.stdin)['resources']['$(1)']['$(2)']['$(3)'])")

guard-subscriptions:
	@test -n "$(TARGET)" || { echo "error: name the target, e.g. 'make subscriptions TARGET=test' (subscriptions/targets/<env>.yml)"; exit 2; }
	@test -f subscriptions/targets/$(TARGET).yml || { echo "error: no subscriptions/targets/$(TARGET).yml (copy subscriptions/target.example.yml there and name its target $(TARGET))"; exit 2; }

subscriptions: guard-subscriptions
	@$(SUBS_ENV) uv run python infra/registry.py --target $(TARGET) --phase before-deploy
	@$(SUBS_ENV) cd subscriptions && $(BUNDLE) deploy -t $(TARGET)
	@$(SUBS_ENV) cd subscriptions && $(BUNDLE) run -t $(TARGET) subscription_api >/dev/null && echo "started subscription_api"
	@$(SUBS_ENV) uv run python infra/registry.py --target $(TARGET) --phase after-deploy
	@$(SUBS_ENV) cd subscriptions && for p in subscription_hub; do $(BUNDLE) run -t $(TARGET) --no-wait $$p >/dev/null 2>&1 && echo "started $$p" || echo "running $$p"; done
	@$(SUBS_ENV) cd subscriptions && printf 'subscription API: %s (contract: /docs)\n' "$$($(DBX) apps get $(call subs_resource,apps,subscription_api,name) -t $(TARGET) -o json | python3 -c 'import sys,json;print(json.load(sys.stdin)["url"])')"

subscriptions-stop: guard-subscriptions
	@$(SUBS_ENV) cd subscriptions && for p in subscription_hub; do $(DBX) pipelines stop $(call subs_resource,pipelines,$$p,id) -t $(TARGET) >/dev/null && echo "stopped $$p"; done
	@$(SUBS_ENV) cd subscriptions && $(DBX) apps stop $(call subs_resource,apps,subscription_api,name) -t $(TARGET) >/dev/null 2>&1 && echo "stopped subscription_api" || true

# Environment words are goals too; make them no-ops.
$(ENVS):
	@:
