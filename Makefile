GO ?= go
PYTHON ?= python3
.PHONY: all test verify demo
all:
	mkdir -p bin
	$(GO) build -o bin/kvnode ./cmd/kvnode
	$(GO) build -o bin/checkhistory ./cmd/checkhistory
test:
	$(GO) test -race ./...
verify: all
	$(PYTHON) tools/verify.py results
	$(PYTHON) -m comparisons.journal_cuts
	$(PYTHON) -m comparisons.receipts.verify
	$(PYTHON) -m unittest comparisons.receipts.test_verify
	$(PYTHON) -m comparisons.receipts.view
demo: all
	$(PYTHON) tools/faults.py --out runs/fault-demo
