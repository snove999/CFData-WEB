#!/usr/bin/env bash
set -euo pipefail

# 在 macOS (Xcode + XcodeGen + Go + Node) 环境下构建 CFData-WEB 未签名 iOS IPA。
# 产物：默认输出到 dist/CFData-WEB-ios-arm64-unsigned.ipa（可通过 OUTPUT_IPA 覆盖）。

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IOS_DIR="$ROOT_DIR/ios"
VERSION="${VERSION:-$(git -C "$ROOT_DIR" describe --tags --abbrev=0 2>/dev/null || echo dev)}"
MARKETING_VERSION="${VERSION#v}"
if ! printf '%s' "$MARKETING_VERSION" | grep -Eq '^[0-9]+(\.[0-9]+){1,2}$'; then
  MARKETING_VERSION="2.0.2"
fi
BUILD_NUMBER="${BUILD_NUMBER:-1}"
OUTPUT_IPA="${OUTPUT_IPA:-$ROOT_DIR/dist/CFData-WEB-ios-arm64-unsigned.ipa}"
GOMOBILE_VERSION="${GOMOBILE_VERSION:-v0.0.0-20261011034528-197770444867}"

echo "==> CFData-WEB iOS unsigned IPA build"
echo "    VERSION=$VERSION (MARKETING_VERSION=$MARKETING_VERSION, BUILD=$BUILD_NUMBER)"
echo "    OUTPUT_IPA=$OUTPUT_IPA"

cd "$ROOT_DIR"

echo "==> 1/6 Fetch embedded CA bundle"
./scripts/fetch-ca.sh --force

echo "==> 2/6 Build official v2 frontend (internal/webui/dist)"
if [ ! -d "$ROOT_DIR/web/node_modules" ]; then
  (cd "$ROOT_DIR/web" && npm ci)
fi
(cd "$ROOT_DIR/web" && npm run build)

echo "==> 3/6 Install gomobile/gobind and build CFDataMobile.xcframework"
go install "golang.org/x/mobile/cmd/gomobile@${GOMOBILE_VERSION}"
go install "golang.org/x/mobile/cmd/gobind@${GOMOBILE_VERSION}"
GOPATH_BIN="$(go env GOPATH)/bin"
export PATH="${GOPATH_BIN}:$PATH"
gomobile init

mkdir -p "$IOS_DIR/Frameworks"
rm -rf "$IOS_DIR/Frameworks/CFDataMobile.xcframework"
gomobile bind \
  -target=ios/arm64 \
  -iosversion=16.0 \
  -ldflags "-s -w -X github.com/PoemMisty/CFData-WEB/mobile.Version=${VERSION}" \
  -o "$IOS_DIR/Frameworks/CFDataMobile.xcframework" \
  ./mobile

echo "==> 4/6 Stage seed assets into ios/Resources/assets"
rm -rf "$IOS_DIR/Resources/assets"
mkdir -p "$IOS_DIR/Resources/assets"
cp "$ROOT_DIR/assets/ip.csv" "$IOS_DIR/Resources/assets/"
cp "$ROOT_DIR/assets/locations.json" "$IOS_DIR/Resources/assets/"

echo "==> 5/6 Generate Xcode project and build unsigned Release app"
(cd "$IOS_DIR" && xcodegen generate)

DERIVED_DATA="$IOS_DIR/build/DerivedData"
rm -rf "$DERIVED_DATA"
xcodebuild \
  -project "$IOS_DIR/CFDataIOS.xcodeproj" \
  -scheme CFDataIOS \
  -configuration Release \
  -sdk iphoneos \
  -arch arm64 \
  -derivedDataPath "$DERIVED_DATA" \
  MARKETING_VERSION="$MARKETING_VERSION" \
  CURRENT_PROJECT_VERSION="$BUILD_NUMBER" \
  CODE_SIGNING_ALLOWED=NO \
  CODE_SIGNING_REQUIRED=NO \
  CODE_SIGN_IDENTITY="" \
  DEVELOPMENT_TEAM="" \
  build

APP_PATH="$DERIVED_DATA/Build/Products/Release-iphoneos/CFDataIOS.app"
if [ ! -d "$APP_PATH" ]; then
  echo "ERROR: Expected app bundle not found at $APP_PATH" >&2
  exit 1
fi

echo "==> 6/6 Package unsigned IPA"
STAGE_DIR="$IOS_DIR/build/ipa-stage"
rm -rf "$STAGE_DIR"
mkdir -p "$STAGE_DIR/Payload" "$(dirname "$OUTPUT_IPA")"
cp -R "$APP_PATH" "$STAGE_DIR/Payload/CFDataIOS.app"
rm -f "$OUTPUT_IPA"
(cd "$STAGE_DIR" && zip -qry "$OUTPUT_IPA" Payload)

ls -lh "$OUTPUT_IPA"
echo "==> Done: $OUTPUT_IPA"
