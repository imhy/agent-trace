.PHONY: up infra-up down test test-stage-b test-stage-c test-stage-d check-memwal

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

test-stage-b:
	cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --bins
	cargo test --locked -p trajectory-catalog --test publish -- --ignored
	python3 crates/trajectory-conformance/tests/stage_b.py

test-stage-c:
	cargo build --locked -p trajectory-ingest -p trajectory-writer -p trajectory-query --features trajectory-model/crash-tests --bins
	python3 crates/trajectory-conformance/tests/stage_c.py

test-stage-d:
	cargo run --locked -p trajectory-conformance --features memwal-probe --example memwal_positions
