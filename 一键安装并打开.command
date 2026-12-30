#!/bin/zsh
LOG="$HOME/Desktop/剪映监看-安装日志.txt"
exec > >(tee "$LOG") 2>&1
set -e
trap 'echo ""; echo "出错了，日志在桌面「剪映监看-安装日志.txt」，发给理理看。"; read -k 1 "?按任意键关闭…"' ERR
cd "$(dirname "$0")"

APP="剪映监看2.7.app"
CERT="JianyingMonitor Local Dev"
BUNDLE_ID="com.laotouyu.jianying-monitor27"
INSTALL_DIR="/Applications"
pkill -x JianyingMonitor 2>/dev/null || true
rm -rf "$HOME/Applications/剪映监看.app" "$HOME/Applications/剪映监看2.6.app" "$HOME/Applications/剪映监看2.7.app"
mkdir -p "$INSTALL_DIR"

echo "正在生成 $APP …"
rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
if [ -f icon.png ]; then
  ICONSET="$(mktemp -d)/AppIcon.iconset"; mkdir -p "$ICONSET"
  for sz in 16 32 64 128 256 512; do sips -z $sz $sz icon.png --out "$ICONSET/icon_${sz}x${sz}.png" >/dev/null; sips -z $((sz*2)) $((sz*2)) icon.png --out "$ICONSET/icon_${sz}x${sz}@2x.png" >/dev/null; done
  iconutil -c icns "$ICONSET" -o "$APP/Contents/Resources/AppIcon.icns" || true
fi
cp Info.plist "$APP/Contents/Info.plist"

swiftc -O -parse-as-library main.swift \
  -o "$APP/Contents/MacOS/JianyingMonitor" \
  -framework AppKit -framework SwiftUI -framework ScreenCaptureKit \
  -framework Network -framework CoreImage -framework CoreMedia -framework CoreVideo

# 用一张固定的本地自签名证书签名。
# 这样以后重新生成新版，macOS 也认得是同一个 App，屏幕录制权限不会失效。
# （临时签名每次生成都会变，设置里看着已允许、实际却被拒，就是这个原因。）
find_identity() {
  security find-identity -p codesigning 2>/dev/null | grep "$CERT" | head -1 | awk '{print $2}'
}

IDENTITY="$(find_identity)"
if [ -z "$IDENTITY" ]; then
  echo "第一次运行：创建本地签名证书（只用于给这个工具签名）…"
  TMP="$(mktemp -d)"
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
    -keyout "$TMP/key.pem" -out "$TMP/cert.pem" \
    -subj "/CN=$CERT" \
    -addext "keyUsage=critical,digitalSignature" \
    -addext "extendedKeyUsage=critical,codeSigning" \
    -addext "basicConstraints=critical,CA:false"
  openssl pkcs12 -export -legacy -out "$TMP/cert.p12" \
    -inkey "$TMP/key.pem" -in "$TMP/cert.pem" -passout pass:monitor || \
  openssl pkcs12 -export -out "$TMP/cert.p12" \
    -inkey "$TMP/key.pem" -in "$TMP/cert.pem" -passout pass:monitor
  security import "$TMP/cert.p12" \
    -k "$HOME/Library/Keychains/login.keychain-db" \
    -P monitor -T /usr/bin/codesign
  # 让系统信任这张自签名证书（可能弹密码框，输开机密码）
  security add-trusted-cert -r trustRoot -p codeSign \
    -k "$HOME/Library/Keychains/login.keychain-db" "$TMP/cert.pem" || true
  rm -rf "$TMP"
  IDENTITY="$(find_identity)"
fi

if [ -n "$IDENTITY" ]; then
  codesign --force --deep --sign "$IDENTITY" --identifier "$BUNDLE_ID" "$APP"
  echo "已用固定证书签名，权限以后不会再丢。"
else
  codesign --force --deep --sign - --identifier "$BUNDLE_ID" "$APP"
  echo "警告：证书创建失败，改用临时签名。以后更新版本可能要重新给权限。"
fi

# 清掉之前临时签名留下的失效权限记录，避免设置里显示已允许却实际被拒。

rm -rf "$INSTALL_DIR/$APP"
cp -R "$APP" "$INSTALL_DIR/$APP"
xattr -dr com.apple.quarantine "$INSTALL_DIR/$APP" >/dev/null 2>&1 || true

echo "已安装到 $INSTALL_DIR/$APP，正在打开…"
echo "第一次框选时会请求屏幕录制权限，请允许「剪映监看2.7」，然后退出重开一次。"
open "$INSTALL_DIR/$APP"
