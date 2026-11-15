.PHONY: build pack
build:
	mkdir -p bin
	go build -trimpath -o bin/xmpp-worker ./cmd/xmpp-worker

pack:
	bash scripts/pack.sh dist
