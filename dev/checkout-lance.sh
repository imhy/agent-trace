#!/bin/sh
set -eu

cd "$(git rev-parse --show-toplevel)"
path=vendor/lance
pin=$(git rev-parse ":$path")
git submodule init -- "$path"
if [ -e "$path/.git" ] && git -C "$path" cat-file -e "$pin^{commit}" 2>/dev/null; then
    git submodule update --no-fetch -- "$path"
    exit
fi

# The bundle contains the candidate commits since the public v14.0.3 release.
# Rewrite the clone URL only for this update so the checkout keeps its upstream.
upstream=$(git config --get submodule.lance.url)
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
mirror="$temp/lance.git"
git clone --bare --depth 1 --single-branch --branch v14.0.3 -- "$upstream" "$mirror"
git -C "$mirror" fetch --no-tags "$PWD/dev/lance-a5019f151.bundle" \
    refs/heads/feat/bounded-manifest-open:refs/heads/native-candidate
if [ "$(git -C "$mirror" rev-parse refs/heads/native-candidate)" != "$pin" ]; then
    echo "Lance bundle does not match the vendor/lance gitlink $pin" >&2
    exit 1
fi
git -c protocol.file.allow=always -c "url.file://$mirror.insteadOf=$upstream" \
    submodule update --init -- "$path"
