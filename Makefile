IMAGE_REPO   := localhost:5001/density-demo/stateful-agent
IMAGE        := $(IMAGE_REPO):latest
ATESPACE     := density-demo
ACTORS       := 250
SUBSTRATE_DIR ?= ../substrate
WORKER_IMAGE ?=

.PHONY: build-push-local resolve-worker-image resolve-agent-image render-manifests deploy seed dashboard burst burst-parking statusz verify-pinball teardown

build-push-local:
	docker build -t $(IMAGE) .
	docker push $(IMAGE)

# Resolves the ateworker-gvisor image already deployed in your kind cluster,
# or publishes it from SUBSTRATE_DIR if no WorkerPool exists yet.
resolve-worker-image:
	@if [ -n "$(WORKER_IMAGE)" ]; then \
		echo "$(WORKER_IMAGE)"; \
	else \
		IMG=$$(kubectl get workerpool -A -o jsonpath='{.items[?(@.spec.sandboxClasses[0].name=="gvisor")].spec.workerImage}' | awk '{print $$1}'); \
		if [ -z "$$IMG" ]; then \
			IMG=$$(cd "$(SUBSTRATE_DIR)" && ATE_INSTALL_KIND=true go run ./cmd/ate-setup publish worker-images | sed -n 's/^ateworker-gvisor: //p'); \
		fi; \
		if [ -z "$$IMG" ]; then \
			echo "ERROR: could not resolve ateworker-gvisor image. Pass WORKER_IMAGE=... or set SUBSTRATE_DIR=..." >&2; \
			exit 1; \
		fi; \
		echo "$$IMG"; \
	fi

# Resolves the digest-pinned reference for the pushed stateful-agent image.
resolve-agent-image:
	@DIGEST=$$(docker inspect --format='{{range .RepoDigests}}{{println .}}{{end}}' $(IMAGE) 2>/dev/null | grep '^$(IMAGE_REPO)@sha256:' | head -n 1); \
	if [ -z "$$DIGEST" ]; then \
		SHA=$$(curl -fsSI \
			-H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
			http://localhost:5001/v2/density-demo/stateful-agent/manifests/latest | awk 'tolower($$1)=="docker-content-digest:" {sub(/\r$$/, "", $$2); print $$2}'); \
		if [ -n "$$SHA" ]; then DIGEST="$(IMAGE_REPO)@$$SHA"; fi; \
	fi; \
	if [ -z "$$DIGEST" ]; then \
		echo "ERROR: could not resolve digest for $(IMAGE). Run 'make build-push-local' first." >&2; \
		exit 1; \
	fi; \
	echo "$$DIGEST"

render-manifests:
	@WORKER_IMG=$$($(MAKE) -s resolve-worker-image); \
	AGENT_IMG=$$($(MAKE) -s resolve-agent-image); \
	echo "Using WorkerPool image: $$WORKER_IMG"; \
	echo "Using Agent image:      $$AGENT_IMG"; \
	sed "s|__WORKER_IMAGE__|$$WORKER_IMG|g" manifests/workerpool-8.yaml.tmpl > manifests/workerpool-8.yaml; \
	sed "s|__AGENT_IMAGE__|$$AGENT_IMG|g" manifests/stateful-agent-template.yaml.tmpl > manifests/stateful-agent-template.yaml

deploy: build-push-local render-manifests
	kubectl apply -f manifests/workerpool-8.yaml
	kubectl -n density-demo rollout status deployment/density-workers --timeout=180s
	kubectl ate create atespace $(ATESPACE) || true
	kubectl ate create actor-template -f manifests/stateful-agent-template.yaml
	@echo "Waiting for Golden Snapshot to finish building..."
	@until kubectl ate get actor-templates -a $(ATESPACE) | awk 'NR>1 && $$2=="stateful-agent" && $$3!="" && $$3!="DISABLED" {found=1} END{exit !found}'; do \
		sleep 2; \
	done
	kubectl ate get actor-templates -a $(ATESPACE)

seed:
	@echo "Registering $(ACTORS) stateful actors (all start SUSPENDED with 0 pods)..."
	@seq -w 1 $(ACTORS) | xargs -P 16 -I{} sh -c \
		'kubectl ate create actor "agent-{}" -a $(ATESPACE) --template stateful-agent >/dev/null 2>&1 || true'
	@echo "Done. Total actors registered:"
	@kubectl ate get actors -a $(ATESPACE) | grep -c '^$(ATESPACE)[[:space:]]*agent-'

dashboard:
	go run ./cmd/dashboard --atespace $(ATESPACE) --spotlight-actor agent-042 --port 8090

statusz:
	kubectl -n ate-system port-forward deployment/atenet-router 4040:4040

burst:
	go run ./cmd/burst-driver \
		--atespace $(ATESPACE) \
		--actors $(ACTORS) \
		--concurrency 6 \
		--work-ms 1200 \
		--idle-suspend-after 2s \
		--spotlight-actor agent-042

burst-parking:
	go run ./cmd/burst-driver \
		--atespace $(ATESPACE) \
		--actors $(ACTORS) \
		--concurrency 10 \
		--work-ms 1500 \
		--idle-suspend-after 1s \
		--spotlight-actor agent-042

verify-pinball:
	kubectl ate suspend actor agent-042 -a $(ATESPACE) || true
	kubectl ate get actor agent-042 -a $(ATESPACE)

teardown:
	@seq -w 1 $(ACTORS) | xargs -P 16 -I{} sh -c \
		'kubectl ate delete actor "agent-{}" -a $(ATESPACE) >/dev/null 2>&1 || true'
	kubectl ate delete actor-template stateful-agent -a $(ATESPACE) || true
	kubectl ate delete atespace $(ATESPACE) || true
	kubectl delete -f manifests/workerpool-8.yaml --ignore-not-found