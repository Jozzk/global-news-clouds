#!/bin/bash
# 本机 X 动态采集：住宅网络 + Clash 代理跑一轮分片，把结果写进 docs/x.json 并推回仓库。
# 由 launchd（com.jozzk.xcollect）每 15 分钟叫一次；也可以手动执行。
set -u
cd "$(dirname "$0")" || exit 1

export X_PROXY="${X_PROXY:-http://127.0.0.1:7897}"
PY="${PY:-/usr/bin/python3}"
LOG="docs/.x_run.log"

# 代理没开就直接退出，别浪费一轮
if ! /usr/bin/curl -s -o /dev/null --max-time 8 -x "$X_PROXY" https://api.x.com/1.1/guest/activate.json; then
  echo "$(date -u +%FT%TZ) 代理不可用，跳过" >> "$LOG"
  exit 0
fi

"$PY" xcollect.py \
  --shards 4 --workers 6 --per-account 5 \
  --source-timeout 25 --deadline 900 --cap 4000 \
  --baseline docs/x.json --out docs/x.json \
  >> "$LOG" 2>&1

git add docs/x.json docs/x_users.json 2>/dev/null
if git diff --cached --quiet; then
  echo "$(date -u +%FT%TZ) 无变化" >> "$LOG"
  exit 0
fi
git -c user.name=Jozzk -c user.email=Jozzk@users.noreply.github.com \
    commit -q -m "chore: X 动态更新 $(date -u +%m-%d\ %H:%M)"
git push -q origin main && echo "$(date -u +%FT%TZ) 已推送" >> "$LOG"
