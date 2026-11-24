.PHONY: up down test check-memwal

up:
	docker compose up --build --detach --wait
	python3 dev/check_minio.py

down:
	docker compose down

test:
	cargo test --workspace --locked
	python3 -m unittest discover -s crates/trajectory-conformance/tests -p 'test_*.py'

check-memwal:
	cargo check --locked -p trajectory-conformance --features memwal-probe --example memwal_api
