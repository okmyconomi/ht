#!/bin/bash
# 《进化》一键更新：从 jsDelivr CDN 拉 GitHub 公开仓库最新版（国内可通，免注册）
set -e
REPO="${1:-okmyconomi/ht@main/evolution-game}"
BASE="https://cdn.jsdelivr.net/gh/${REPO}"
TS=$(date +%s)
TMP=$(mktemp -d)
echo "拉取 $BASE ..."
curl -fsSL --connect-timeout 15 -o "$TMP/server.js" "$BASE/server.js?v=$TS"
curl -fsSL --connect-timeout 15 -o "$TMP/index.html" "$BASE/public/index.html?v=$TS"
curl -fsSL --connect-timeout 15 -o "$TMP/three.min.js" "$BASE/public/three.min.js?v=$TS"
curl -fsSL --connect-timeout 15 -o "$TMP/package.json" "$BASE/package.json?v=$TS"
# 基本校验
head -c 20 "$TMP/index.html" | grep -qi '<!doctype\|<html' || { echo "index.html 校验失败，取消更新"; exit 1; }
sudo mkdir -p /opt/tribe/public /opt/tribe/backups
[ -f /opt/tribe/data/tribe.db ] && sudo cp /opt/tribe/data/tribe.db "/opt/tribe/backups/tribe-$(date +%Y%m%d%H%M%S).db" || true
sudo cp "$TMP/server.js" /opt/tribe/server.js
sudo cp "$TMP/package.json" /opt/tribe/package.json
sudo cp "$TMP/index.html" /opt/tribe/public/index.html
sudo cp "$TMP/three.min.js" /opt/tribe/public/three.min.js
rm -rf "$TMP"
sudo sed -i 's|/usr/bin/node|/usr/local/bin/node|' /etc/systemd/system/tribe.service 2>/dev/null || true
sudo systemctl daemon-reload
sudo systemctl restart tribe
sleep 2
curl -s http://127.0.0.1:3100/healthz; echo
echo "DONE 更新完成，存档未动"
