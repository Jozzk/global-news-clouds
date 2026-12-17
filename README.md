# 全球新闻实时看板（GitHub Actions 版）

一台本地机器直连不了 Google News / BBC / NYT，也扛不住 9000 个源的扇出。这个仓库把采
集搬到 GitHub 的机器上跑，你本地只打开一个网页。

```
GitHub Actions（海外机房，能直连所有新闻源）
  ├── realtime.yml  每 10 分钟：大型媒体 + GDELT 全球事件流 + 热榜 + 重点国家 Google News
  ├── tail.yml      每小时一片：长尾 8600 个源分 10 片轮转，约 10 小时滚完
  └── x.yml         每小时：X 通道体检（不采集，原因见下）
        ↓ 产出（不写进 git，避免仓库被数据撑爆）
   docs/realtime.json  +  docs/tail.json  +  docs/x.json  +  docs/index.html
        ↓ GitHub Pages
   https://<你的用户名>.github.io/<仓库名>/      ← 你只需要打开这个
```

X 动态（表格里 2777 个账号）走的是另一条路，因为 **X 封数据中心 IP**：Actions 上
guest token 能拿到，但 GraphQL 一律 429/451，nitter 镜像全部 403/451。
所以 X 采集跑在**本机**（住宅网络 + 代理），产物推到单提交的 `xdata` 分支，
Actions 只负责从 `raw.githubusercontent.com/.../xdata/docs/x.json` 取回来一起发布：

```
本机 run_x.sh（launchd 每 15 分钟，走 X_PROXY 代理）
  └── xcollect.py --shards 4   每轮抓 1/4 账号，4 片轮转 ≈ 1 小时覆盖全部 2777 个
        ↓ git push -f xdata（永远只有一个提交，主干不被数据撑爆）
  Actions：realtime / tail / x 发布时把 x.json 一并带上 Pages
```

`global_news_merged.py` 是你的原始脚本，**一行没改**，只作为采集引擎被 `collect.py` 调用。

## 上线四步（约 5 分钟）

### 1. 建仓库

GitHub → New repository → 名字随意（例如 `global-news`）→ **必须选 Public** → Create。

> 为什么必须 Public：Public 仓库的 Actions 分钟数完全免费（本方案每天约用 300+ 分钟），
> 而且 GitHub Pages 在 Public 仓库上免费。数据本身就是公开新闻，放 Public 没有隐私问题。

### 2. 上传文件

把这 5 个东西传上去（网页拖拽也行，注意 `.github` 是隐藏目录，要把整个文件夹拖进去）：

```
collect.py
global_news_merged.py
README.md
.github/workflows/realtime.yml
.github/workflows/tail.yml
docs/index.html
docs/.nojekyll
```

用命令行更稳（在本文件夹里执行）：

```bash
git init -b main
git add -A
git commit -m "init"
git remote add origin https://github.com/<你的用户名>/global-news.git
git push -u origin main
```

### 3. 开 Pages

仓库 → Settings → Pages → **Source 选 `GitHub Actions`**（不要选 branch，数据是由 workflow 发布上去的）。

### 4. 手动跑一次

仓库 → Actions → 左边选 **realtime** → 右边 **Run workflow** → 绿色按钮。

跑完（约 2~5 分钟）页面就会自动上线。之后它每 10 分钟自己更新。

## 你会得到什么

- 网页：时间线 + 搜索 + 国家筛选 + 时间窗筛选 + 「只看本轮新增」
- 数据：`https://<用户名>.github.io/<仓库>/realtime.json`，可以直接喂给你的程序

JSON 结构（每条）：

```json
{"article_id":"...", "title":"...", "url":"...", "publisher":"...",
 "published_utc":"2026-12-16T07:40:00+00:00", "age_hours":0.4,
 "target_country_name":"United States", "language":"en",
 "tier":"google_news", "is_new":true, "first_seen_utc":"..."}
```

顶层的 `sources_ok` / `sources_failed` / `stats` / `failures` 是这一轮的健康状况，
哪个源挂了、挂在哪一步都能看到。

## X 动态是怎么抓的

X 官方 API 免费档基本不给读（每月 100 条），付费档 100 美元/月起。这里走免鉴权链路：

1. `POST https://api.x.com/1.1/guest/activate.json` + 公开 web bearer → 拿 guest token
2. GraphQL `UserByScreenName` → 用户名换数字 id（结果缓存在 `docs/x_users.json`，只查一次）
3. GraphQL `UserTweets` → 最近 20 条（含转推过滤、长推文 `note_tweet` 全文、图片地址）

一个 guest token 大约只够 10~15 个请求，所以脚本维护 token 池，用完就申请新的
（实测连续申请 25 个全部成功）；某个通道连续失败会熔断，不会 2777 个账号挨个去撞。

实测数据：单轮 695 个账号约 5 分钟，成功率 87%（605/694），产出 1100+ 条动态。

**为什么必须本机跑**：GitHub 机房 IP 被 X 拉黑，Actions 里跑只能拿到 429/451。
本机之所以能跑，是因为走了代理（`X_PROXY`，默认 `http://127.0.0.1:7897`，即 Clash 的混合端口）。

### 本机部分怎么维护

```bash
cd global-news-cloud
./run_x.sh                 # 手动跑一轮（会自己推 xdata 分支）
tail -f docs/.x_run.log    # 看日志
launchctl list | grep xcollect        # 定时任务是否在
launchctl bootout gui/$(id -u)/com.jozzk.xcollect   # 停掉定时任务
```

定时任务文件：`~/Library/LaunchAgents/com.jozzk.xcollect.plist`（每 900 秒一次，开机自启）。
电脑睡眠时不跑，醒来会补；代理没开的那一轮直接跳过，不会污染数据。

## 想调整

| 想要 | 改哪里 |
|---|---|
| 更新更勤 | `realtime.yml` 的 cron，GitHub 最小 5 分钟；实际常有 3~15 分钟延迟 |
| 长尾更快滚完 | `tail.yml` 的 `--shards 4` 并把 cron 改 `*/15`（约 1 小时滚完全量） |
| 只要头部、更省力 | 删掉 `tail.yml`，只留 realtime |
| 换重点国家 | `collect.py` 顶部 `REALTIME_COUNTRIES` |
| 改并发 | `--workers`（云端 24~32 合适，别超过 48，会触发对方限流） |
| X 更新更快 | 把 `run_x.sh` 的 `--shards 4` 改成 `2`（每轮一半账号，15 分钟一轮≈半小时全覆盖） |
| X 只看重点账号 | 把 `accounts.json` 裁到前 N 个（表格顺序就是优先级） |
| 换代理端口 | `run_x.sh` 里的 `X_PROXY`，或改 plist 的 `EnvironmentVariables` |

## 排查

- **Actions 里红叉**：点进去看 `Collect` 那步日志，通常会打印 `[plan] ... [done] ...`
- **源大量失败**：看 `docs/*.json` 里的 `failures` 字段，`status` 是 `timeout` 还是 `http_error`
- **GDELT 429**：脚本已按官方要求限速（1 次/5 秒），如果整片失败就是当天配额被同机房 IP 用掉了，下一轮会恢复
- **页面空白**：先直接打开 `docs/realtime.json` 的线上地址，能打开说明是页面问题，打不开说明 Pages 没配好

## 本地试跑（不用等 Actions）

```bash
python3 collect.py --mode realtime --limit 15 --workers 6 --source-timeout 10 --out /tmp/test.json
```

本地网络到不了 Google News 时会大量失败，属正常——只用来验证代码路径。
