#!/bin/bash
# 本机 X 动态采集：住宅网络 + 代理跑一轮分片，把结果推到 xdata 分支（单提交，force push）。
# 由 launchd（com.jozzk.xcollect）每 15 分钟叫一次；也可以手动执行。
#
# 为什么不提交进 main：x.json 每轮约 700KB，进 main 一天就是几十 MB，仓库会被撑爆。
# xdata 分支每次只有一个提交，pages 工作流会从 raw.githubusercontent 取它。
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

[ -s docs/x.json ] || { echo "$(date -u +%FT%TZ) 本轮无产出" >> "$LOG"; exit 0; }

TMP="$(mktemp -d)"
mkdir -p "$TMP/docs"
cp docs/x.json "$TMP/docs/x.json"
[ -f docs/x_users.json ] && cp docs/x_users.json "$TMP/docs/x_users.json"

(
  cd "$TMP" || exit 1
  git init -q
  git checkout -q -b xdata
  git add docs
  git -c user.name=Jozzk -c user.email=Jozzk@users.noreply.github.com \
      commit -q -m "x data $(date -u +%FT%TZ)"
  git push -q -f "git@github.com:Jozzk/global-news-clouds.git" xdata
) && echo "$(date -u +%FT%TZ) 已推送 xdata（$(wc -c < docs/x.json | tr -d ' ') 字节）" >> "$LOG"

rm -rf "$TMP"
