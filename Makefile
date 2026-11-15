.PHONY: build pack
build:
	mkdir -p bin
	go build -trimpath -o bin/cookies-worker ./cmd/cookies-worker

pack:
	bash scripts/pack.sh dist
