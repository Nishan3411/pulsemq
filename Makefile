.PHONY: build web cluster demo test e2e sdk-test

build:            ## bin/pulsemq, with the committed dashboard build
	go build -p 3 -o bin/pulsemq ./cmd/pulsemq

web:              ## rebuild the dashboard into internal/webui/dist
	cd web && npm ci && npm test && npm run build

cluster: build    ## three local brokers, dashboard on http://127.0.0.1:7160
	bin/pulsemq cluster

demo:             ## the shop example on its own cluster
	examples/ecommerce/run.sh

test:             ## vet, unit, simulation and in-process cluster tests
	go vet ./...
	go test -race -p 3 ./client ./cmd/... ./internal/...

e2e:              ## kills real broker processes; ports 7170-7199
	go test -count=1 -race -v ./test/e2e   # -count=1: Go would replay the last result, even after PULSEMQ_E2E_RACE changed

sdk-test: build   ## Python, Node.js and Java clients against real brokers
	cd sdk/python && $${PYTHON:-python3} -m unittest -v tests/test_client.py
	cd sdk/node && npm test
	sdk/java/test.sh
