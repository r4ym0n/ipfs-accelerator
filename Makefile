PYTHON ?= python3
TEST_PYTHON := $(shell if test -x .venv/bin/python; then printf '%s' .venv/bin/python; else printf '%s' $(PYTHON); fi)

.PHONY: build test test-field compose-config package-smoke check docker-smoke

build:
	./deploy/build.sh

test: build test-field

test-field:
	PYTHONPATH=fetchd/src:deploy/r129:deploy/r128 $(TEST_PYTHON) -m pytest -q deploy/field

compose-config:
	docker compose config -q

package-smoke:
	PYTHON=$(PYTHON) ./deploy/field/build.sh
	test -x dist/ipfs-accelerator-0.4.0-rc.4-linux-amd64/acceleratord
	test -f dist/ipfs-accelerator-0.4.0-rc.4-linux-amd64/service.py
	test -f dist/ipfs-accelerator-0.4.0-rc.4-linux-amd64/logo.lock

check: test compose-config package-smoke

docker-smoke:
	docker build --target release -t ipfs-accelerator:ci .
