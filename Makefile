.PHONY: test demo
test:
	go test -race -count=1 ./...

demo:
	go run ./cmd/demo
