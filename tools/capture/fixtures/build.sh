#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
cd "$root"
out=$root/target/capture-aya
suite=$root/target/capture-fixture-tools
mkdir -p "$out" "$suite/debs"
if [[ ! -x "$suite/usr/lib/go-1.22/bin/go" || ! -e "$suite/usr/include/android/openssl/ssl.h" ]]; then
    (cd "$suite/debs" && apt-get download golang-1.22-go golang-1.22-src android-libboringssl android-libboringssl-dev)
    for package in "$suite"/debs/*.deb; do dpkg-deb -x "$package" "$suite"; done
fi
export GOROOT=$suite/usr/lib/go-1.22
CGO_ENABLED=0 "$GOROOT/bin/go" build -o "$out/go-fixture" tools/capture/fixtures/client.go
lib=$suite/usr/lib/x86_64-linux-gnu/android
cc tools/capture/fixtures/client.c -o "$out/openssl-fixture" -lssl -lcrypto
cc -I"$suite/usr/include/android" tools/capture/fixtures/client.c -o "$out/boringssl-fixture" -L"$lib" -Wl,--disable-new-dtags,-rpath,"$lib" -lssl -Wl,--no-as-needed -lcrypto
clang -target bpf -O2 -g -c tools/capture/aya/probes.c -o "$out/probes.o"
CARGO_TARGET_DIR="$out" cargo build --locked --manifest-path tools/capture/aya/Cargo.toml --bins
