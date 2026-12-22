#!/usr/bin/env bash
# Builds the workspace packages, packs them into ./vendor and installs them beside Expo.
# Tarballs rather than links: Metro does not resolve a linked package's peers from the app.
set -euo pipefail
cd "$(dirname "$0")"
app=$PWD
root=$(cd ../.. && pwd)

(cd "$root" && bun install --frozen-lockfile && bunx turbo run build --filter=@streamd/react)
mkdir -p vendor
for name in core aptos react; do
  (cd "$root/packages/$name" && bun pm pack --quiet --filename "$app/vendor/streamd-$name.tgz")
done
# npm keeps an installed file: dependency whose version did not change, so drop the old copies.
rm -rf node_modules/@streamd package-lock.json
npm install --no-audit --no-fund --prefer-offline
