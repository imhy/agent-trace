.PHONY: viewer-wasm test-stage-l test-stage-k test-stage-j capture-image test-stage-i test-stage-h

.PHONY: test-stage-g-fixtures test-stage-g bench-stage-g

.PHONY: up infra-up down test test-stage-b test-stage-c test-stage-d check-memwal stage-e-infra bench-stage-e test-stage-f bench-stage-f

up: infra-up
	docker compose --profile stage-b build ingest
	docker compose --profile stage-b up --no-build --pull never --detach --wait

infra-up:
	docker compose up --build --detach --wait postgres minio
	python3 dev/check_minio.py

down:
	docker compose --profile stage-b down

test:
	cargo test --workspace --locked
	python3 -m unittest discover -s crates/trajectory-conformance/tests -p 'test_*.py'

check-memwal:
	cargo check --locked -p trajectory-conformance --features memwal-probe --example memwal_api

.PHONY: smoke-e21
smoke-e21:
	cargo build --locked -p trajectory-journal -p trajectory-ingest -p trajectory-writer -p trajectory-query --features trajectory-model/crash-tests --bins
	cargo test --locked -p trajectory-journal --lib frame::tests
	python3 crates/trajectory-conformance/tests/step32.py

.PHONY: smoke-e22
smoke-e22:
	$(MVP_BUILD)
	cargo test --locked -p trajectory-journal --lib identity::tests
	python3 crates/trajectory-conformance/tests/step33.py

.PHONY: smoke-e23
smoke-e23:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/step34.py

.PHONY: smoke-e24
smoke-e24:
	$(MVP_BUILD)
	cargo test --locked -p trajectory-query --lib seven_states
	python3 crates/trajectory-conformance/tests/step35.py

.PHONY: smoke-e25
smoke-e25:
	$(MVP_BUILD)
	cargo test --locked -p trajectory-trace --lib sidecar
	python3 crates/trajectory-conformance/tests/step36.py

.PHONY: smoke-e26
smoke-e26:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/step37.py

.PHONY: smoke-e27
smoke-e27:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/step38.py

.PHONY: smoke-e28
smoke-e28: capture-image
	$(MVP_BUILD)
	tools/capture/fixtures/build.sh
	python3 crates/trajectory-conformance/tests/step39.py

.PHONY: smoke-e29
smoke-e29: viewer-wasm
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/step40.py

test-stage-b:
	cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --bins
	cargo test --locked -p trajectory-catalog --test publish -- --ignored
	python3 crates/trajectory-conformance/tests/stage_b.py

test-stage-c:
	cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --features trajectory-model/crash-tests --bins
	python3 crates/trajectory-conformance/tests/stage_c.py

test-stage-d:
	cargo run --locked -p trajectory-conformance --features memwal-probe --example memwal_positions

STAGE_E_SECONDS ?= 1800
stage-e-infra:
	@test -n "$(STAGE_E_DIR)" || { echo "Set STAGE_E_DIR to the benchmark directory"; exit 1; }
	mkdir -p "$(STAGE_E_DIR)/pgdata" "$(STAGE_E_DIR)/minio-data"
	docker compose -p trajectory-stage-e -f compose.yaml -f dev/compose.stage-e.yaml up --build --detach --wait postgres minio
	python3 dev/check_minio.py

bench-stage-e:
	@test -n "$(STAGE_E_DIR)" || { echo "Set STAGE_E_DIR to the benchmark directory"; exit 1; }
	cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --bins
	python3 crates/trajectory-conformance/tests/stage_e.py --output "$(STAGE_E_DIR)/measurement" --seconds "$(STAGE_E_SECONDS)" $(STAGE_E_ARGS)

test-stage-f:
	cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --bins --example row_mapping_trial
	python3 crates/trajectory-conformance/tests/stage_f.py --verify-row-remap

bench-stage-f: STAGE_E_ARGS = --concurrent-reads
bench-stage-f: bench-stage-e
	python3 crates/trajectory-conformance/tests/stage_f_scale.py --output "$(STAGE_E_DIR)/measurement"

.PHONY: bench-stage-f-ordered
bench-stage-f-ordered:
	@test -d "$(STAGE_E_DIR)" || { echo "Set STAGE_E_DIR to the benchmark directory"; exit 1; }
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_f_ordered.py --output "$(STAGE_E_DIR)/stage-f-ordered.json"

.PHONY: smoke-mvp bench-mvp-local

smoke-mvp:
	python3 crates/trajectory-conformance/tests/stage_m.py smoke

.PHONY: benchmark-manifest
benchmark-manifest:
	python3 crates/trajectory-conformance/tests/blueprint_bench.py --manifest

bench-mvp-local:
	python3 crates/trajectory-conformance/tests/stage_m.py bench

MVP_BUILD = cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --bins

test-stage-g: test-stage-g-fixtures test-stage-d

test-stage-g-fixtures:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_g.py

# The existing CI job starts PostgreSQL and MinIO before the journal probe.
ifeq ($(GITHUB_ACTIONS),true)
test-stage-d: test-stage-g-fixtures
endif

test-stage-h:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_h.py

test-stage-i:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_i.py

capture-image:
	docker build -t agent-trace-capture:local dev/capture

test-stage-j: capture-image
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_j.py

test-stage-k:
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_k.py

viewer-wasm:
	cargo build --manifest-path viewer/wasm/Cargo.toml --target-dir viewer/wasm/target --release --locked --target wasm32-unknown-unknown

test-stage-l: viewer-wasm
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_l.py

bench-stage-g:
	@test -n "$(STAGE_E_DIR)" || { echo "Set STAGE_E_DIR to the fresh benchmark directory"; exit 1; }
	$(MVP_BUILD)
	python3 crates/trajectory-conformance/tests/stage_g_bench.py --out "$(or $(MVP_STAGE_G_REPORT),doc/benchmarks/stage-g-v0.5-qualification.json)" --measurement "$(STAGE_E_DIR)/measurement"
