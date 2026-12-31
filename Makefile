PYTHON ?= python3
TEST_PYTHON := $(shell if test -x .venv/bin/python; then printf '%s' .venv/bin/python; else printf '%s' $(PYTHON); fi)

.PHONY: build test test-field compose-config package-smoke check docker-smoke

build:
	./deploy/build.sh

test: build test-field

test-field:
	PYTHONPATH=services/fetchd/src:services/field $(TEST_PYTHON) -m pytest -q tests/field

compose-config:
	docker compose config -q

package-smoke:
	PYTHON=$(PYTHON) ./deploy/production/build.sh
	test -x dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64/acceleratord
	test -x dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64/bsc-blockfeed
	test -f dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64/service.py
	test -x dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64/feed-ab.sh
	PYTHONPATH=dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64 $(TEST_PYTHON) -c "import service, fetchd, watch, probe, ads, feed_ab, geyser_pb2"

check: test compose-config package-smoke

docker-smoke:
	docker build --target release -t ipfs-accelerator:ci .
	docker run --rm --entrypoint python ipfs-accelerator:ci -c "import service, fetchd, watch, probe, ads, feed_ab, geyser_pb2"
