#!/usr/bin/env python3
"""X（推特）账号动态采集器 —— 面向「全球X账号整合表」里的 2777 个账号。

为什么不用 X 官方 API：免费档基本不给读（每月 100 条），付费档 100 美元/月起。

实际走的路子（免鉴权）：
  1. 拿 guest token：POST https://api.x.com/1.1/guest/activate.json  + 公开的 web bearer
  2. 用户名换数字 id：GraphQL UserByScreenName
  3. 拉最近推文：GraphQL UserTweets（count=20，带游标）
  一个 guest token 有请求配额，所以这里维护一个 token 池：遇到 429/403 就丢掉换新的。

注意：X 会封数据中心 IP。GitHub Actions 的 IP 段能不能用要看实测（docs/x_probe.json 里有记录）；
如果机房 IP 被封，就在住宅网络（比如本机）上跑，用 X_PROXY 指定代理，产物推到仓库即可。

备选通道（nitter RSS / syndication / twitterapi.io）保留在 providers 里，
哪个通了就走哪个，全挂也不会报错，只是本轮没数据。
"""
from __future__ import annotations

import argparse
import email.utils
import html
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
BEARER = ("AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejRCOuH5E6I8xnZz4puTs%3D1Zv7ttfk8LF81IUq16cHjhLTvJu4FA"
          "33AGWWjCpTnA")

# GraphQL 的 queryId 会随 X 前端更新而变，这里放多个候选，哪个通用哪个
QID_USER_BY_NAME = ["sLVLhk0bGj3MVFEKTdax1w", "NimuplG1OB7Fd2btCLdBOw", "2ICDjqPd81tulZcYrtpTuQ"]
QID_USER_TWEETS = ["E3opETHurmVJflFsUBVuUQ", "V7H0Ap3_Hh2FyS75OCDO3Q", "HuTx74BxAnezK1gWvYY7zg"]

FEATURES = {
    "rweb_tipjar_consumption_enabled": True,
    "responsive_web_graphql_exclude_directive_enabled": True,
    "verified_phone_label_enabled": False,
    "creator_subscriptions_tweet_preview_api_enabled": True,
    "responsive_web_graphql_timeline_navigation_enabled": True,
    "responsive_web_graphql_skip_user_profile_image_extensions_enabled": False,
    "communities_web_enable_tweet_community_results_fetch": True,
    "c9s_tweet_anatomy_moderator_badge_enabled": True,
    "articles_preview_enabled": True,
    "responsive_web_edit_tweet_api_enabled": True,
    "graphql_is_translatable_rweb_tweet_is_translatable_enabled": True,
    "view_counts_everywhere_api_enabled": True,
    "longform_notetweets_consumption_enabled": True,
    "responsive_web_twitter_article_tweet_consumption_enabled": True,
    "tweet_awards_web_tipping_enabled": False,
    "creator_subscriptions_quote_tweet_preview_enabled": False,
    "freedom_of_speech_not_reach_fetch_enabled": True,
    "standardized_nudges_misinfo": True,
    "tweet_with_visibility_results_prefer_gql_limited_actions_policy_enabled": True,
    "rweb_video_timelines_logger_enabled": False,
    "longform_notetweets_rich_text_read_enabled": True,
    "longform_notetweets_inline_media_enabled": True,
    "responsive_web_enhance_cards_enabled": False,
}

NITTERS = [
    ("xcancel", "https://xcancel.com/{h}/rss"),
    ("nitter_poast", "https://nitter.poast.org/{h}/rss"),
    ("nitter_lightbrd", "https://lightbrd.com/{h}/rss"),
    ("nitter_privacy", "https://nitter.privacyredirect.com/{h}/rss"),
]
SYNDICATION = "https://syndication.twitter.com/srv/timeline-profile/screen-name/{h}?showReplies=false"
TWITTERAPI = "https://api.twitterapi.io/twitter/user/last_tweets?userName={h}"

TAG_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")
STATUS_RE = re.compile(r"/status(?:es)?/(\d{8,25})")
X_TIME_FMT = "%a %b %d %H:%M:%S %z %Y"

PROXY = os.environ.get("X_PROXY", "").strip()


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def clean(text: str) -> str:
    text = html.unescape(text or "")
    text = TAG_RE.sub(" ", text)
    return WS_RE.sub(" ", text).strip()


def parse_time(raw: str) -> str | None:
    raw = (raw or "").strip()
    if not raw:
        return None
    try:
        return iso(datetime.strptime(raw, X_TIME_FMT))
    except Exception:
        pass
    try:
        return iso(email.utils.parsedate_to_datetime(raw))
    except Exception:
        pass
    try:
        return iso(datetime.fromisoformat(raw.replace("Z", "+00:00")))
    except Exception:
        return None


class Http:
    """带代理、连接复用、超时的小客户端。"""

    def __init__(self, timeout: float):
        self.timeout = timeout

    def _open(self, req):
        if PROXY:
            op = urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": PROXY, "https": PROXY}))
            return op.open(req, timeout=self.timeout)
        return urllib.request.urlopen(req, timeout=self.timeout)

    def get(self, url: str, headers: dict | None = None) -> tuple[int, str]:
        h = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"}
        h.update(headers or {})
        try:
            with self._open(urllib.request.Request(url, headers=h)) as r:
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            try:
                return e.code, e.read().decode("utf-8", "replace")
            except Exception:
                return e.code, ""
        except Exception as e:
            raise RuntimeError(type(e).__name__) from e

    def post(self, url: str, headers: dict | None = None, data: bytes = b"") -> tuple[int, str]:
        h = {"User-Agent": UA, "Accept": "*/*", "Content-Length": "0"}
        h.update(headers or {})
        req = urllib.request.Request(url, headers=h, data=data, method="POST")
        try:
            with self._open(req) as r:
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            try:
                return e.code, e.read().decode("utf-8", "replace")
            except Exception:
                return e.code, ""


class TokenPool:
    """guest token 池：按需申请，失效就换新的。"""

    def __init__(self, http: Http, max_tokens: int = 60):
        self.http = http
        self.max_tokens = max_tokens
        self.tokens: list[str] = []
        self.lock = threading.Lock()
        self.created = 0
        self.failed = 0

    def acquire(self, tries: int = 3) -> str | None:
        for _ in range(tries):
            with self.lock:
                if self.tokens:
                    return self.tokens.pop()
                if self.created >= self.max_tokens:
                    return None
                self.created += 1
            tok = self._new()
            if tok:
                return tok
            time.sleep(1.5)
        return None

    def _new(self) -> str | None:
        try:
            status, body = self.http.post("https://api.x.com/1.1/guest/activate.json",
                                          {"Authorization": f"Bearer {BEARER}"})
            if status == 200:
                tok = json.loads(body).get("guest_token")
                if tok:
                    return tok
        except Exception:
            pass
        with self.lock:
            self.failed += 1
        return None

    def release(self, token: str | None, ok: bool):
        if token and ok:
            with self.lock:
                self.tokens.append(token)


class Collector:
    def __init__(self, args, accounts):
        self.args = args
        self.accounts = accounts
        self.http = Http(args.source_timeout)
        self.pool = TokenPool(self.http, args.max_tokens)
        self.retries = args.source_retries
        self.lock = threading.Lock()
        self.stats = {"ok": 0, "empty": 0, "timeout": 0, "http_error": 0,
                      "error": 0, "not_found": 0, "abandoned": 0}
        self.provider_hits: dict[str, int] = {}
        self.provider_fails: dict[str, int] = {}
        self.tripped: set[str] = set()
        self.items: list[dict] = []
        self.id_cache: dict[str, str] = {}
        self.deadline = time.time() + args.deadline
        self.qid_user = QID_USER_BY_NAME[0]
        self.qid_tweets = QID_USER_TWEETS[0]

    # ---------- GraphQL ----------
    def _gql(self, qid: str, op: str, variables: dict, token: str):
        url = (f"https://x.com/i/api/graphql/{qid}/{op}?variables="
               + urllib.parse.quote(json.dumps(variables, separators=(",", ":")))
               + "&features=" + urllib.parse.quote(json.dumps(FEATURES, separators=(",", ":"))))
        return self.http.get(url, {
            "Authorization": f"Bearer {BEARER}",
            "x-guest-token": token,
            "x-twitter-active-user": "yes",
            "x-twitter-client-language": "en",
            "Referer": "https://x.com/",
            "Accept": "application/json",
        })

    def resolve_id(self, handle: str) -> tuple[str | None, str]:
        key = handle.lower()
        with self.lock:
            if key in self.id_cache:
                return self.id_cache[key], "cache"
        for qid in [self.qid_user] + [q for q in QID_USER_BY_NAME if q != self.qid_user]:
            token = self.pool.acquire()
            if not token:
                return None, "no_token"
            try:
                status, body = self._gql(qid, "UserByScreenName",
                                         {"screen_name": handle}, token)
            except RuntimeError:
                self.pool.release(token, True)
                return None, "timeout"
            if status == 422 and "Internal" in body:
                continue                     # queryId 过期，换下一个
            if status == 429 or status == 403:
                continue                     # 这个 token 限额了，丢掉
            self.pool.release(token, True)
            try:
                rest = json.loads(body)["data"]["user"]["result"]
                if rest.get("__typename") == "UserUnavailable":
                    return None, "not_found"
                rid = rest.get("rest_id")
                if rid:
                    with self.lock:
                        self.id_cache[key] = rid
                        self.qid_user = qid
                    return rid, "ok"
            except Exception:
                return None, "error"
        return None, "error"

    def tweets_of(self, handle: str, uid: str) -> tuple[list[dict] | None, str]:
        vars_ = {"userId": uid, "count": self.args.per_account + 15,
                 "includePromotedContent": True,
                 "withQuickPromoteEligibilityTweetFields": True,
                 "withVoice": True, "withV2Timeline": True}
        for qid in [self.qid_tweets] + [q for q in QID_USER_TWEETS if q != self.qid_tweets]:
            token = self.pool.acquire()
            if not token:
                return None, "no_token"
            try:
                status, body = self._gql(qid, "UserTweets", vars_, token)
            except RuntimeError:
                self.pool.release(token, True)
                return None, "timeout"
            if status in (429, 403):
                continue
            if status != 200:
                self.pool.release(token, True)
                return None, "http_error"
            self.pool.release(token, True)
            try:
                data = json.loads(body)
                self.qid_tweets = qid
                return self._parse_tweets(data, handle), "ok"
            except Exception:
                return None, "error"
        return None, "error"

    def _parse_tweets(self, data: dict, handle: str) -> list[dict]:
        out = []
        try:
            result = data["data"]["user"]["result"]
            instructions = result["timeline_v2"]["timeline"]["instructions"]
        except Exception:
            return out
        for ins in instructions:
            for entry in ins.get("entries", []) or []:
                content = entry.get("content", {})
                t = (content.get("itemContent", {})
                     .get("tweet_results", {}).get("result"))
                if not t:
                    continue
                if t.get("__typename") == "TweetWithVisibilityResults":
                    t = t.get("tweet", {})
                core = t.get("core", {}).get("user_results", {}).get("result", {})
                if core.get("rest_id") and core["rest_id"] != self.id_cache.get(handle.lower()):
                    continue                                   # 转推别人的内容，跳过
                lg = t.get("legacy", {})
                tid = t.get("rest_id") or lg.get("id_str")
                text = lg.get("full_text") or ""
                note = (t.get("note_tweet", {}).get("note_tweet_results", {})
                        .get("result", {}).get("text"))
                if note:
                    text = note
                if not tid or not text:
                    continue
                media = None
                for m in (lg.get("extended_entities", {}) or {}).get("media", []) or []:
                    if m.get("type") == "photo":
                        media = m.get("media_url_https")
                        break
                out.append({
                    "id": f"x_{tid}",
                    "handle": handle,
                    "text": clean(text),
                    "url": f"https://x.com/{handle}/status/{tid}",
                    "published_utc": parse_time(lg.get("created_at") or ""),
                    "provider": "gql",
                    "likes": lg.get("favorite_count"),
                    "replies": lg.get("reply_count"),
                    "retweets": lg.get("retweet_count"),
                    "media": media,
                })
        return out

    # ---------- 其它通道（兜底） ----------
    def try_nitter(self, provider: str, tmpl: str, handle: str):
        url = tmpl.format(h=urllib.parse.quote(handle))
        try:
            status, body = self.http.get(url, {"Accept": "application/rss+xml, application/xml"})
        except RuntimeError:
            return None, "timeout"
        if status != 200 or not body:
            return None, "http_error"
        try:
            root = ET.fromstring(body)
        except Exception:
            return None, "error"
        out = []
        for item in root.iter("item"):
            link = (item.findtext("link") or "").strip()
            m = STATUS_RE.search(link)
            if not m:
                continue
            text = clean(item.findtext("title") or "") or clean(item.findtext("description") or "")
            if not text:
                continue
            out.append({"id": f"x_{m.group(1)}", "handle": handle, "text": text,
                        "url": f"https://x.com/{handle}/status/{m.group(1)}",
                        "published_utc": parse_time(item.findtext("pubDate") or ""),
                        "provider": provider})
        return out, "ok"

    def fetch_account(self, acc):
        handle = acc["h"]
        uid, why = self.resolve_id(handle)
        if uid:
            items, status = self.tweets_of(handle, uid)
            if items is not None:
                return acc, items, status
            last = status
        else:
            last = why if why in ("not_found",) else "error"

        # GraphQL 挂了才走兜底，避免无谓消耗
        for provider, tmpl in NITTERS:
            if provider in self.tripped:
                continue
            items, status = self.try_nitter(provider, tmpl, handle)
            with self.lock:
                self.provider_hits[provider] = self.provider_hits.get(provider, 0) + \
                    (1 if items else 0)
                if not items:
                    n = self.provider_fails.get(provider, 0) + 1
                    self.provider_fails[provider] = n
                    if n >= self.args.provider_trip:
                        self.tripped.add(provider)
            if items is not None:
                return acc, items, status
        return acc, None, last

    def run(self):
        t0 = time.time()
        targets = self.accounts[: self.args.limit] if self.args.limit else self.accounts
        with ThreadPoolExecutor(max_workers=self.args.workers) as pool:
            futures = [pool.submit(self.fetch_account, a) for a in targets]
            done = 0
            for fut in futures:
                if time.time() > self.deadline:
                    self.stats["abandoned"] = len(futures) - done
                    for f in futures:
                        f.cancel()
                    break
                try:
                    acc, items, status = fut.result()
                except Exception:
                    done += 1
                    continue
                done += 1
                if items:
                    self.stats["ok"] += 1
                    for it in items:
                        it["name"] = acc["n"]
                        it["field"] = acc.get("f", "")
                        self.items.append(it)
                elif status in self.stats:
                    self.stats[status] += 1
                else:
                    self.stats["error"] += 1
        self.elapsed = round(time.time() - t0, 1)

    def payload(self):
        return {
            "mode": "x",
            "shard": f"{self.args.shard}/{self.args.shards}" if self.args.shards > 1 else None,
            "generated_utc": iso(now_utc()),
            "elapsed_seconds": self.elapsed,
            "accounts_planned": len(self.accounts[: self.args.limit] if self.args.limit else self.accounts),
            "accounts_with_posts": self.stats["ok"],
            "sources_ok": self.stats["ok"],
            "sources_failed": sum(v for k, v in self.stats.items() if k != "ok"),
            "item_count": len(self.items),
            "new_items": 0,
            "tokens_created": self.pool.created,
            "provider_hits": self.provider_hits,
            "tripped": sorted(self.tripped),
            "stats": dict(self.stats),
            "items": self.items,
        }


SLIM = ("id", "handle", "name", "field", "text", "url", "published_utc",
        "first_seen_utc", "is_new", "provider", "likes", "replies", "retweets",
        "media", "kind")


def merge(baseline, fresh, cap: int, per_account: int):
    old = {it.get("id"): it for it in (baseline or {}).get("items", [])}
    merged = {}
    for it in fresh:
        prev = old.get(it["id"])
        it["first_seen_utc"] = (prev or {}).get("first_seen_utc") or it.get("published_utc") or iso(now_utc())
        it["is_new"] = not prev
        it["kind"] = "x"
        merged[it["id"]] = it

    cutoff = now_utc() - timedelta(hours=24)
    for k, it in old.items():
        if k in merged:
            continue
        ts = it.get("published_utc") or it.get("first_seen_utc")
        try:
            if ts and datetime.fromisoformat(ts.replace("Z", "+00:00")) < cutoff:
                continue
        except Exception:
            pass
        it = dict(it)
        it["is_new"] = False
        merged[k] = it

    rows = sorted(merged.values(),
                  key=lambda i: (i.get("published_utc") or i.get("first_seen_utc") or ""),
                  reverse=True)
    kept, per = [], {}
    for it in rows:
        h = (it.get("handle") or "").lower()
        if per.get(h, 0) >= per_account:
            continue
        per[h] = per.get(h, 0) + 1
        kept.append({k: it.get(k) for k in SLIM if it.get(k) is not None})
        if len(kept) >= cap:
            break
    return kept, sum(1 for i in kept if i.get("is_new"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--accounts", default=str(ROOT / "accounts.json"))
    ap.add_argument("--baseline", default=str(ROOT / "docs" / "x.json"))
    ap.add_argument("--out", default=str(ROOT / "docs" / "x.json"))
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--source-timeout", type=float, default=25)
    ap.add_argument("--source-retries", type=int, default=0)
    ap.add_argument("--provider-trip", type=int, default=4)
    ap.add_argument("--max-tokens", type=int, default=600)
    ap.add_argument("--per-account", type=int, default=5)
    ap.add_argument("--cap", type=int, default=4000)
    ap.add_argument("--deadline", type=int, default=1800)
    ap.add_argument("--shard", type=int, default=-1, help="0 起的片号；-1 表示按状态文件自动轮转")
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument("--state", default=str(ROOT / "docs" / ".x_shard_state"))
    ap.add_argument("--id-cache", default=str(ROOT / "docs" / "x_users.json"))
    ap.add_argument("--probe", action="store_true")
    args = ap.parse_args()

    accounts = json.loads(Path(args.accounts).read_text(encoding="utf-8"))
    if args.probe:
        probe(args)
        return

    baseline = None
    try:
        baseline = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
    except Exception:
        pass

    # id 缓存：换 handle→数字 id 最费请求，缓存下来之后每轮只花 1 次请求/账号
    id_cache = {}
    try:
        id_cache = json.loads(Path(args.id_cache).read_text(encoding="utf-8"))
    except Exception:
        pass

    # 分片：2777 个账号一轮跑不完，切成 N 片轮转，每片单独一轮
    shard = args.shard
    if shard < 0 and args.shards > 1:
        try:
            shard = int(Path(args.state).read_text().strip() or "0")
        except Exception:
            shard = 0
        Path(args.state).parent.mkdir(parents=True, exist_ok=True)
        Path(args.state).write_text(str((shard + 1) % args.shards))
    if args.shards > 1 and shard >= 0:
        accounts = [a for i, a in enumerate(accounts) if i % args.shards == shard]
    if args.limit:
        accounts = accounts[:args.limit]

    c = Collector(args, accounts)
    c.id_cache = dict(id_cache)
    c.run()
    try:
        Path(args.id_cache).write_text(json.dumps(c.id_cache, ensure_ascii=False, separators=(",", ":")),
                                       encoding="utf-8")
    except Exception:
        pass
    items, new_n = merge(baseline, c.items, args.cap, args.per_account)
    data = c.payload()
    data["items"] = items
    data["item_count"] = len(items)
    data["new_items"] = new_n
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(json.dumps({k: v for k, v in data.items() if k != "items"}, ensure_ascii=False, indent=2))
    print(f"[写出] {out}  {out.stat().st_size / 1024:.0f} KB")


def probe(args):
    """三件事：能不能拿 token、能不能换 id、能不能拿推文。结果写 docs/x_probe.json。"""
    http = Http(args.source_timeout)
    report = {"checked_utc": iso(now_utc()), "proxy": bool(PROXY), "steps": {}}

    status, body = 0, ""
    try:
        status, body = http.post("https://api.x.com/1.1/guest/activate.json",
                                 {"Authorization": f"Bearer {BEARER}"})
        report["steps"]["1_guest_token"] = {"status": status, "body": body[:160]}
    except Exception as e:
        report["steps"]["1_guest_token"] = {"status": f"conn:{e}"}
    token = ""
    try:
        token = json.loads(body).get("guest_token", "")
    except Exception:
        pass

    if token:
        c = Collector(args, [])
        c.id_cache = {}
        uid, why = c.resolve_id("BBCWorld")
        report["steps"]["2_user_id"] = {"status": why, "id": uid, "query_id": c.qid_user}
        if uid:
            items, st = c.tweets_of("BBCWorld", uid)
            report["steps"]["3_tweets"] = {
                "status": st, "count": len(items or []),
                "sample": (items or [{}])[0].get("text", "")[:80],
                "query_id": c.qid_tweets,
            }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
