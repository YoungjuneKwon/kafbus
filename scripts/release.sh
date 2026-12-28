#!/usr/bin/env bash
# Build the release artefacts in dist/.
#
#   ./scripts/release.sh                 # version from git describe
#   VERSION=v0.1.0 ./scripts/release.sh  # explicit version
#
# Produces, with CGO disabled, statically linked binaries:
#   dist/kafbus-linux-amd64
#   dist/kafbus-linux-arm64
#   dist/ai-bus-gateway-linux-amd64
#   dist/ai-bus-gateway-linux-arm64
#   dist/checksums.txt              SHA-256 of every file above
#
# Creating the GitHub release is a separate, deliberate step:
#   gh release create "${VERSION}" dist/* --title "kafbus ${VERSION}" --notes-file dist/notes.md

set -euo pipefail

cd "$(dirname "$0")/.."

version="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}"
commit="${COMMIT:-$(git rev-parse --short HEAD 2>/dev/null || echo unknown)}"
build_date="${BUILD_DATE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"
dist="dist"

ldflags="-s -w \
  -X github.com/YoungjuneKwon/kafbus/internal/buildinfo.Version=${version} \
  -X github.com/YoungjuneKwon/kafbus/internal/buildinfo.Commit=${commit} \
  -X github.com/YoungjuneKwon/kafbus/internal/buildinfo.Date=${build_date}"

rm -rf "${dist}"
mkdir -p "${dist}"

build() {
  local name="$1" pkg="$2" arch="$3"
  echo "==> ${name}-linux-${arch}"
  CGO_ENABLED=0 GOOS=linux GOARCH="${arch}" GOARM="" \
    go build -trimpath -ldflags "${ldflags}" -o "${dist}/${name}-linux-${arch}" "./${pkg}"
  chmod +x "${dist}/${name}-linux-${arch}"
}

for arch in amd64 arm64; do
  build kafbus cmd/kafbus "${arch}"
  build ai-bus-gateway cmd/ai-bus-gateway "${arch}"
done

echo "==> checksums"
(
  cd "${dist}"
  sha256sum ./* > checksums.txt
)

echo "==> release notes"
cat > "${dist}/notes.md" <<EOF
# kafbus ${version}

Kafka AI message bus: gateway, one-shot client and message router (\`kafbus route\`, see docs/ROUTE.md).

## Binaries

| File | Purpose |
|---|---|
| \`kafbus-linux-amd64\` | client, gateway and router, linux amd64 |
| \`kafbus-linux-arm64\` | client, gateway and router, linux arm64 |
| \`ai-bus-gateway-linux-amd64\` | gateway under its former name, linux amd64 |
| \`ai-bus-gateway-linux-arm64\` | gateway under its former name, linux arm64 |

Verify a download with \`sha256sum -c checksums.txt\`.

Built ${build_date} from ${commit} with CGO disabled.

## Quick start

\`\`\`bash
export KAFBUS_GATEWAY_URL="https://bus.example.com"
export KAFBUS_URL_HASH_KEY="..."
export KAFBUS_TOKEN="..."
./kafbus send --to other.endpoint --text "hello" --wait 50s
./kafbus inbox --json
\`\`\`

The gateway needs \`--url-hash-key\`, \`--kafka-bootstrap\` and \`--token-map\`; see
README.md and deploy/.
EOF

echo
echo "built for ${version} (${commit}):"
ls -lh "${dist}"
echo
echo "publish with:"
echo "  gh release create ${version} ${dist}/kafbus-linux-amd64 ${dist}/kafbus-linux-arm64 \\"
echo "      ${dist}/ai-bus-gateway-linux-amd64 ${dist}/ai-bus-gateway-linux-arm64 \\"
echo "      ${dist}/checksums.txt --title \"kafbus ${version}\" --notes-file ${dist}/notes.md"
