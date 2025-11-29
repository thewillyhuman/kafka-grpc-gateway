all: build-debug build-release

build-debug:
	cargo build

build-release:
	cargo build --release

gen-certs:
	./tools/gen_certs.sh

clean:
	cargo clean
	rm -rf certs

.PHONY: all build-debug build-release clean gen-certs
