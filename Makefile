# Build/run fluxq. The DEFAULT queue is river + Postgres (durable). Use
# `--memory` (or `make run-memory`) for an offline run with no database.
# `make fluxion` = REAL Fluxion matcher (inside the flux-sched .devcontainer).
FLUX_SCHED_ROOT ?= /opt/flux-sched
# The flux-sched release everything is pinned to. REAPI_BINDINGS is the Go
# pseudo-version of the commit that tag points at; Dockerfile.base builds the
# same tag. Bump them together, then rebuild and push the base image.
FLUX_SCHED_VERSION ?= 0.58.0
FLUXQ_BASE_IMAGE ?= ghcr.io/converged-computing/fluxq-base:flux-sched-$(FLUX_SCHED_VERSION)
REAPI_BINDINGS  ?= github.com/flux-framework/flux-sched/resource/reapi/bindings/go@v0.0.0-20261203172022-7f579376e706
DATABASE_URL    ?= postgres://fluxq:fluxq@localhost:5432/fluxq
export DATABASE_URL

BUILDENVVAR = CGO_CFLAGS="-I$(FLUX_SCHED_ROOT)" \
  CGO_LDFLAGS="-L$(FLUX_SCHED_ROOT)/resource -L$(FLUX_SCHED_ROOT)/resource/libjobspec \
    -L$(FLUX_SCHED_ROOT)/resource/reapi/bindings -lresource -ljobspec_conv -lreapi_cli \
    -lflux-idset -lstdc++ -lczmq -ljansson -lhwloc -lboost_system -lflux-hostlist \
    -lboost_graph -lyaml-cpp"

.PHONY: proto base-image all data test build run run-memory fluxion fluxion-test fluxcore fluxcore-test flux-test agent-e2e provisioner-e2e burst-test slurm-test kubernetes-test bench fluxion-bench db-up db-down clean
.DEFAULT_GOAL := build

all:             ## full build: REAL matcher + REAL flux dispatch (-tags fluxion,fluxcore); needs the flux-sched devcontainer
	go get $(REAPI_BINDINGS)
	mkdir -p bin && export $(BUILDENVVAR); go build -tags "fluxion fluxcore" -ldflags '-w' -o bin/fluxq ./cmd/fluxq

proto:           ## regenerate Go and Python from proto/ (needs: pip install grpcio-tools; go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2 google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1)
	PATH="$$PATH:$$(go env GOPATH)/bin" python3 -m grpc_tools.protoc -I proto \
	  --go_out=. --go_opt=module=github.com/converged-computing/fluxq \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/converged-computing/fluxq \
	  --python_out=client/py --grpc_python_out=client/py --pyi_out=client/py \
	  $$(cd proto && find . -name '*.proto' | sed 's|^\./||')

data:            ## regenerate the JGF dataset
	go run ./cmd/fluxq-datagen

test:            ## unit + integration tests (use the in-memory queue; offline)
	go test ./...

build:           ## the default: bin/fluxq for this machine, and bin/fluxq-linux (static, linux/amd64) for the VM and login nodes
	mkdir -p bin
	CGO_ENABLED=0 go build -o bin/fluxq ./cmd/fluxq
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/fluxq-linux ./cmd/fluxq

serve:           ## start the fleet (empty; memory queue). Register clusters via the CLI.
	go run ./cmd/fluxq serve

serve-sqlite:    ## start the fleet on river + SQLite (durable, no server)
	go run ./cmd/fluxq serve --queue sqlite

serve-postgres:  ## start the fleet on river + Postgres (needs `make db-up`)
	go run ./cmd/fluxq serve --queue postgres

fluxion:         ## REAL Fluxion build (inside .devcontainer); still river+Postgres queue
	go get $(REAPI_BINDINGS)
	mkdir -p bin && export $(BUILDENVVAR); go build -tags fluxion -ldflags '-w' -o bin/fluxq ./cmd/fluxq

fluxion-test:    ## tests with the real matcher compiled in
	go get $(REAPI_BINDINGS)
	export $(BUILDENVVAR); go test -tags fluxion ./...

fluxcore:        ## build with REAL libflux dispatch (-tags fluxcore); k8s dispatch already works without it
	mkdir -p bin && go build -tags fluxcore -ldflags '-w' -o bin/fluxq ./cmd/fluxq

fluxcore-test:   ## test libflux dispatch against a live broker (needs flux)
	flux start bash -c 'go test -tags fluxcore -run Flux -v ./pkg/cluster/'

flux-test:       ## site agent and CLI tests against real Flux: each test starts its own instance (needs flux)
	FLUXQ_REQUIRE_FLUX=1 go test -race -count=1 ./internal/... ./pkg/siteagent/ ./cmd/fluxq/

agent-e2e:       ## site agent end to end: real binary, TLS, real Flux as the site (needs flux; no cgo)
	mkdir -p bin && CGO_ENABLED=0 go build -o bin/fluxq ./cmd/fluxq
	flux start --test-size=4 bash test/e2e-agent.sh

provisioner-e2e: ## a provisioner joins with the pin, takes a job, releases its fleet: real binary, a stand-in cloud (nothing is created; no flux needed)
	mkdir -p bin && CGO_ENABLED=0 go build -o bin/fluxq ./cmd/fluxq
	bash test/e2e-provisioner.sh

burst-test:      ## many jobs at once to two sites under each policy (wait, spread, random, default): where they go, and that all run. Real binary, stand-in clouds
	mkdir -p bin && CGO_ENABLED=0 go build -o bin/fluxq ./cmd/fluxq
	bash test/e2e-burst.sh

slurm-test:      ## site agent on Slurm: backend and allocation tests, then end to end, against the Slurm this machine reaches (short one-node jobs; `bash test/slurm-up.sh` starts one)
	FLUXQ_REQUIRE_SLURM=1 go test -count=1 -run Slurm ./pkg/siteagent/
	mkdir -p bin && CGO_ENABLED=0 go build -o bin/fluxq ./cmd/fluxq
	bash test/e2e-slurm.sh

kubernetes-test: ## site agent on Kubernetes: backend tests and end to end against the cluster kubectl points at (CI uses kind; no cgo)
	FLUXQ_REQUIRE_KUBERNETES=1 go test -count=1 -run Kubernetes ./pkg/siteagent/
	mkdir -p bin && CGO_ENABLED=0 go build -o bin/fluxq-static ./cmd/fluxq
	FLUXQ_BIN=./bin/fluxq-static bash test/e2e-kubernetes.sh

bench:           ## SimMatcher match benchmarks (offline, no toolchain)
	@go test -run x -bench . -benchmem ./pkg/matcher/ > /tmp/fluxq-bench.txt 2>&1 || (cat /tmp/fluxq-bench.txt; exit 1)
	@go run ./cmd/fluxq-benchfmt /tmp/fluxq-bench.txt

fluxion-bench:   ## real Fluxion match benchmarks (inside .devcontainer); compare with `make bench`
	go get $(REAPI_BINDINGS)
	@export $(BUILDENVVAR); go test -tags fluxion -run x -bench . -benchmem ./pkg/matcher/ > /tmp/fluxq-bench.txt 2>&1 || (cat /tmp/fluxq-bench.txt; exit 1)
	@go run ./cmd/fluxq-benchfmt /tmp/fluxq-bench.txt

base-image:      ## build the base image (flux-core + pinned flux-sched + Go) that CI, the release image and the devcontainer start from
	docker build --build-arg FLUX_SCHED_VERSION=$(FLUX_SCHED_VERSION) -t $(FLUXQ_BASE_IMAGE) - < Dockerfile.base
	@echo "built $(FLUXQ_BASE_IMAGE); push it with: docker push $(FLUXQ_BASE_IMAGE)"

db-up:           ## initialize + start a local Postgres and create the fluxq db/role
	@PGBIN=$$(ls -d /usr/lib/postgresql/*/bin | head -1); \
	[ -d /var/lib/pgdata/base ] || (sudo mkdir -p /var/lib/pgdata && sudo chown postgres:postgres /var/lib/pgdata && sudo -u postgres "$$PGBIN/initdb" -D /var/lib/pgdata); \
	sudo -u postgres "$$PGBIN/pg_ctl" -D /var/lib/pgdata -l /tmp/pglog start || true; sleep 2; \
	sudo -u postgres psql -tc "SELECT 1 FROM pg_roles WHERE rolname='fluxq'" | grep -q 1 || sudo -u postgres psql -c "CREATE ROLE fluxq LOGIN SUPERUSER PASSWORD 'fluxq'"; \
	sudo -u postgres psql -tc "SELECT 1 FROM pg_database WHERE datname='fluxq'" | grep -q 1 || sudo -u postgres psql -c "CREATE DATABASE fluxq OWNER fluxq"

kind-up:          ## create a local kind cluster (context: kind-fluxq) for k8s dispatch
	kind create cluster --config .devcontainer/default/kind-config.yaml

kind-down:        ## delete the local kind cluster
	kind delete cluster --name fluxq

db-down:         ## stop the local Postgres
	@PGBIN=$$(ls -d /usr/lib/postgresql/*/bin | head -1); sudo -u postgres "$$PGBIN/pg_ctl" -D /var/lib/pgdata stop || true

clean:
	rm -rf bin
