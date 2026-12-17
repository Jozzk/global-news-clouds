#!/usr/bin/env python3
"""X（推特）账号动态采集器。

背景：X 官方 API 的免费档基本不给读（每月 100 条），付费档 100 美元/月起。
所以这里走「免鉴权镜像」多路兜底：

    provider           地址                                             说明
    xcancel            https://xcancel.com/{h}/rss                      Nitter 系 RSS，最稳
    nitter_poast       https://nitter.poast.org/{h}/rss                  Nitter 系 RSS
    nitter_lightbrd    https://lightbrd.com/{h}/rss                     Nitter 系 RSS
    nitter_privacy     https://nitter.privacyredirect.com/{h}/rss       Nitter 系 RSS
    syndication        https://syndication.twitter.com/srv/timeline-profile/screen-name/{h}
                                                                       X 官方嵌件接口，无需鉴权
    twitterapi_io      https://api.twitterapi.io/twitter/user/last_tweets?userName={h}
                                                                       付费（0.15 美元/千条），有 key 才启用

每个账号按顺序试 provider，成功即停。某个 provider 连续失败到阈值就在本轮内熔断，
避免 2777 个账号每个都去撞一个已经死掉的站点。

输出 x.json：与 news 的 realtime.json / tail.json 并列，字段对齐，页面可混排。
"""
from __future__ import annotations

import argparse
import email.utils
import html
import json
import os
import re
import sys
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
STATUS_RE = re.compile(r"/status(?:es)?/(\d+)")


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
        return iso(email.utils.parsedate_to_datetime(raw))
    except Exception:
        pass
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%fZ"):
        try:
            dt = datetime.strptime(raw.replace("Z", "+0000") if fmt.endswith("%z") else raw, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return iso(dt)
        except Exception:
            continue
    return None


class Fetcher:
    """每个 provider 一个实例：自带连接复用、超时、重试。"""

    def __init__(self, timeout: float = 20.0):
        self.timeout = timeout
        self.local = threading.local()

    def get(self, url: str) -> tuple[int, str]:
        req = urllib.request.Request(url, headers={
            "User-Agent": UA,
            "Accept": "application/rss+xml, application/xml, text/html;q=0.9, */*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        })
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            return e.code, ""
        except Exception as e:  # 超时 / DNS / TLS 一律按 0 处理
            raise RuntimeError(type(e).__name__) from e


# ---------- 解析器 ----------

def parse_nitter_rss(body: str, handle: str, provider: str) -> list[dict]:
    out = []
    root = ET.fromstring(body)
    for item in root.iter("item"):
        link = (item.findtext("link") or "").strip()
        m = STATUS_RE.search(link)
        if not m:
            continue
        tid = m.group(1)
        text = clean(item.findtext("title") or "") or clean(item.findtext("description") or "")
        if not text:
            continue
        out.append({
            "id": f"x_{tid}",
            "handle": handle,
            "text": text,
            "url": f"https://x.com/{handle}/status/{tid}",
            "published_utc": parse_time(item.findtext("pubDate") or ""),
            "provider": provider,
        })
    return out


def parse_syndication(body: str, handle: str) -> list[dict]:
    """官方嵌件页：优先解析 __NEXT_DATA__，退回 timeline-Tweet 标记。"""
    out = []
    m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', body, re.S)
    if m:
        try:
            data = json.loads(m.group(1))
            entries = (data.get("props", {}).get("pageProps", {})
                       .get("timeline", {}).get("entries", []))
            for e in entries:
                t = e.get("content", {}).get("tweet") or {}
                tid = str(t.get("id_str") or "")
                text = clean(t.get("full_text") or t.get("text") or "")
                if not tid or not text:
                    continue
                out.append({
                    "id": f"x_{tid}",
                    "handle": handle,
                    "text": text,
                    "url": f"https://x.com/{handle}/status/{tid}",
                    "published_utc": parse_time(t.get("created_at") or ""),
                    "provider": "syndication",
                    "likes": t.get("favorite_count"),
                    "replies": t.get("reply_count"),
                })
            if out:
                return out
        except Exception:
            pass

    blocks = re.split(r'data-tweet-id="', body)
    for blk in blocks[1:]:
        tid = blk.split('"', 1)[0]
        if not tid.isdigit():
            continue
        tm = re.search(r'<time[^>]+datetime="([^"]+)"', blk)
        pm = re.search(r'<p class="timeline-Tweet-text"[^>]*>(.*?)</p>', blk, re.S)
        if not pm:
            continue
        text = clean(pm.group(1))
        if not text:
            continue
        out.append({
            "id": f"x_{tid}",
            "handle": handle,
            "text": text,
            "url": f"https://x.com/{handle}/status/{tid}",
            "published_utc": parse_time(tm.group(1)) if tm else None,
            "provider": "syndication",
        })
    return out


def parse_twitterapi(body: str, handle: str) -> list[dict]:
    out = []
    data = json.loads(body)
    for t in (data.get("data") or data.get("tweets") or []):
        tid = str(t.get("id") or "")
        text = clean(t.get("text") or "")
        if not tid or not text:
            continue
        out.append({
            "id": f"x_{tid}",
            "handle": handle,
            "text": text,
            "url": t.get("url") or f"https://x.com/{handle}/status/{tid}",
            "published_utc": parse_time(t.get("createdAt") or ""),
            "provider": "twitterapi_io",
            "likes": t.get("likeCount"),
            "replies": t.get("replyCount"),
            "retweets": t.get("retweetCount"),
        })
    return out


# ---------- 主流程 ----------

class Collector:
    def __init__(self, args, accounts):
        self.args = args
        self.accounts = accounts
        self.by_handle = {a["h"].lower(): a for a in accounts}
        self.timeout = args.source_timeout
        self.retries = args.source_retries
        self.lock = threading.Lock()
        self.stats = {"ok": 0, "empty": 0, "timeout": 0, "http_error": 0,
                      "error": 0, "not_found": 0, "abandoned": 0}
        self.provider_hits: dict[str, int] = {}
        self.provider_fails: dict[str, int] = {}
        self.tripped: set[str] = set()
        self.items: list[dict] = []
        self.deadline = time.time() + args.deadline
        self.key = os.environ.get("TWITTERAPI_IO_KEY", "").strip()

    # 某 provider 连续失败过多 → 本轮不再使用
    def available(self, provider: str) -> bool:
        return provider not in self.tripped

    def hit(self, provider: str, ok: bool):
        with self.lock:
            if ok:
                self.provider_hits[provider] = self.provider_hits.get(provider, 0) + 1
                self.provider_fails[provider] = 0
            else:
                n = self.provider_fails.get(provider, 0) + 1
                self.provider_fails[provider] = n
                if n >= self.args.provider_trip:
                    self.tripped.add(provider)

    def try_provider(self, provider: str, url: str, handle: str):
        f = Fetcher(self.timeout)
        try:
            status, body = f.get(url)
        except RuntimeError:
            self.hit(provider, False)
            return None, "timeout"
        if status == 404:
            self.hit(provider, False)
            return None, "not_found"
        if status != 200 or not body:
            self.hit(provider, False)
            return None, "http_error"
        try:
            if provider == "syndication":
                items = parse_syndication(body, handle)
            elif provider == "twitterapi_io":
                items = parse_twitterapi(body, handle)
            else:
                items = parse_nitter_rss(body, handle, provider)
        except Exception:
            self.hit(provider, False)
            return None, "error"
        if items:
            self.hit(provider, True)
            return items, "ok"
        self.hit(provider, True)
        return [], "empty"

    def fetch_account(self, acc):
        handle = acc["h"]
        order = [p for p, tmpl in NITTERS if self.available(p)] + \
                (["syndication"] if self.available("syndication") else []) + \
                (["twitterapi_io"] if self.key and self.available("twitterapi_io") else [])
        last = "error"
        for provider in order:
            tmpl = dict(NITTERS).get(provider) or (SYNDICATION if provider == "syndication" else TWITTERAPI)
            url = tmpl.format(h=urllib.parse.quote(handle))
            for attempt in range(self.retries + 1):
                items, status = self.try_provider(provider, url, handle)
                if items is not None:
                    return acc, items, status
                last = status
                if status == "not_found":
                    break
        return acc, None, last

    def run(self):
        t0 = time.time()
        limit = self.args.limit or len(self.accounts)
        targets = self.accounts[:limit]
        results = []
        with ThreadPoolExecutor(max_workers=self.args.workers) as pool:
            futures = [pool.submit(self.fetch_account, a) for a in targets]
            done = 0
            for fut in futures:
                try:
                    acc, items, status = fut.result(timeout=max(1, self.deadline + 120 - time.time()))
                except Exception:
                    continue
                done += 1
                results.append((acc, items, status))
                if time.time() > self.deadline:
                    # 到点收工，剩下的先不管
                    self.stats["abandoned"] = len(targets) - done
                    break
        for acc, items, status in results:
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
            "generated_utc": iso(now_utc()),
            "elapsed_seconds": self.elapsed,
            "accounts_planned": min(self.args.limit or len(self.accounts), len(self.accounts)),
            "accounts_with_posts": self.stats["ok"],
            "sources_ok": self.stats["ok"],
            "sources_failed": sum(v for k, v in self.stats.items() if k not in ("ok",)),
            "item_count": len(self.items),
            "new_items": sum(1 for i in self.items if i.get("is_new")),
            "provider_hits": self.provider_hits,
            "tripped": sorted(self.tripped),
            "stats": self.stats,
            "items": self.items,
        }


SLIM = ("id", "handle", "name", "field", "text", "url", "published_utc",
        "first_seen_utc", "is_new", "provider", "likes", "replies", "retweets", "kind")


def merge(baseline: dict | None, fresh: list[dict], cap: int, per_account: int) -> tuple[list[dict], int]:
    """以本轮抓到的为准，继承首次见到的时间和 NEW 标记；每个账号最多留 per_account 条。"""
    old = {}
    for it in (baseline or {}).get("items", []):
        old[it.get("id")] = it

    merged = {}
    for it in fresh:
        prev = old.get(it["id"])
        it["first_seen_utc"] = (prev or {}).get("first_seen_utc") or it.get("published_utc") or iso(now_utc())
        it["is_new"] = not prev
        it["kind"] = "x"
        merged[it["id"]] = it

    # 旧数据留 24 小时，避免这轮某个账号超时就把它的动态全抹掉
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
                  key=lambda i: (i.get("published_utc") or i.get("first_seen_utc") or ""), reverse=True)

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
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--source-timeout", type=float, default=20)
    ap.add_argument("--source-retries", type=int, default=1)
    ap.add_argument("--provider-trip", type=int, default=6, help="provider 连续失败多少次后本轮熔断")
    ap.add_argument("--cap", type=int, default=4000)
    ap.add_argument("--per-account", type=int, default=5)
    ap.add_argument("--deadline", type=int, default=900)
    ap.add_argument("--probe", action="store_true", help="只测通道可用性，不写数据")
    args = ap.parse_args()

    accounts = json.loads(Path(args.accounts).read_text(encoding="utf-8"))
    if args.probe:
        probe(accounts, args)
        return

    baseline = None
    try:
        baseline = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
    except Exception:
        pass

    c = Collector(args, accounts)
    c.run()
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


def probe(accounts, args):
    """逐个通道并发打同样的几个账号，报告可用性。"""
    samples = ["BarackObama", "elonmusk", "BillGates", "BBCWorld", "nytimes", "Reuters"]
    channels = NITTERS + [("syndication", SYNDICATION)]
    if os.environ.get("TWITTERAPI_IO_KEY"):
        channels += [("twitterapi_io", TWITTERAPI)]

    def one(provider, tmpl, h):
        url = tmpl.format(h=h)
        t0 = time.time()
        f = Fetcher(args.source_timeout)
        rec = {"h": h}
        try:
            status, body = f.get(url)
        except RuntimeError as e:
            return {"h": h, "status": f"conn:{e}", "sec": round(time.time() - t0, 2)}
        rec.update(status=status, len=len(body))
        try:
            if provider == "syndication":
                n = len(parse_syndication(body, h))
            elif provider == "twitterapi_io":
                n = len(parse_twitterapi(body, h))
            else:
                n = len(parse_nitter_rss(body, h, provider))
            rec["posts"] = n
        except Exception as e:
            rec["parse"] = type(e).__name__
        rec["sec"] = round(time.time() - t0, 2)
        return rec

    report: dict[str, list] = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        jobs = {(p, h): pool.submit(one, p, tmpl, h) for p, tmpl in channels for h in samples}
        for (p, _h), fut in jobs.items():
            report.setdefault(p, []).append(fut.result())
    summary = {}
    for p, rows in report.items():
        ok = sum(1 for r in rows if r.get("posts"))
        summary[p] = {"可用": f"{ok}/{len(rows)}", "detail": rows}
        print(f"{p:18} 可用 {ok}/{len(rows)}", flush=True)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v["可用"] for k, v in summary.items()}, ensure_ascii=False))


if __name__ == "__main__":
    main()
