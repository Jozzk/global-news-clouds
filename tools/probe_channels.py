#!/usr/bin/env python3
"""X 通道体检：拿几个样本账号，把候选通道全打一遍，看谁真能返回推文。

只做诊断，不写业务数据。结果写到 --out（默认 docs/x_probe.json），
部署后可以直接看 https://<site>/x_probe.json。
"""
from __future__ import annotations

import argparse
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

CHANNELS = [
    ("xcancel_rss", "https://xcancel.com/{h}/rss"),
    ("nitter_net_rss", "https://nitter.net/{h}/rss"),
    ("nitter_privacydev", "https://nitter.privacydev.net/{h}/rss"),
    ("nitter_tiekoetter", "https://nitter.tiekoetter.com/{h}/rss"),
    ("nitter_moomoo", "https://nitter.moomoo.me/{h}/rss"),
    ("nitter_kuuro", "https://nitter.kuuro.net/{h}/rss"),
    ("nitter_kylrth", "https://nitter.kylrth.com/{h}/rss"),
    ("nitter_poast", "https://nitter.poast.org/{h}/rss"),
    ("lightbrd_rss", "https://lightbrd.com/{h}/rss"),
    ("syndication", "https://syndication.twitter.com/srv/timeline-profile/screen-name/{h}"),
    ("cdn_syndication", "https://cdn.syndication.twimg.com/timeline/profile?screen_name={h}"),
    ("fxtwitter_profile", "https://api.fxtwitter.com/{h}"),
    ("twstalker", "https://twstalker.com/{h}"),
    ("sotwe", "https://www.sotwe.com/{h}"),
    ("jina_xcancel", "https://r.jina.ai/https://xcancel.com/{h}/rss"),
    ("jina_x", "https://r.jina.ai/https://x.com/{h}"),
    ("rsshub_twitter", "https://rsshub.app/twitter/user/{h}"),
]

SAMPLES = ["BarackObama", "BBCWorld", "nytimes"]


def get(url: str, timeout: float):
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), r.geturl()
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", "replace")
        except Exception:
            body = ""
        return e.code, body, url
    except Exception as e:
        return 0, f"<{type(e).__name__}>", url


def score(body: str) -> dict:
    return {
        "status_ids": len(set(re.findall(r"/status(?:es)?/(\d{8,25})", body))),
        "rss_items": body.count("<item>"),
        "full_text": body.count('"full_text"'),
        "tweet_id_attr": body.count('data-tweet-id="'),
        "login_wall": int(bool(re.search(r"(?i)log in|sign in to|登录", body[:4000]))),
        "len": len(body),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="docs/x_probe.json")
    ap.add_argument("--timeout", type=float, default=15)
    args = ap.parse_args()

    def one(name, tmpl, h):
        url = tmpl.format(h=urllib.parse.quote(h))
        t0 = time.time()
        status, body, final = get(url, args.timeout)
        s = score(body)
        ok = (s["status_ids"] > 0 or s["rss_items"] > 0 or s["full_text"] > 0
              or s["tweet_id_attr"] > 0)
        return {"channel": name, "h": h, "status": status, "final": final[:90],
                "ok": ok, "sec": round(time.time() - t0, 2), **s}

    jobs = [(n, t, h) for n, t in CHANNELS for h in SAMPLES]
    with ThreadPoolExecutor(max_workers=18) as pool:
        rows = list(pool.map(lambda a: one(*a), jobs))

    report = {}
    for r in rows:
        report.setdefault(r["channel"], []).append(r)
    summary = {}
    for name, rs in report.items():
        good = sum(1 for r in rs if r["ok"])
        summary[name] = {"可用": f"{good}/{len(rs)}", "状态码": sorted({r["status"] for r in rs}),
                         "样本": rs}
        print(f"{name:20} 可用 {good}/{len(rs)}  状态 {sorted({r['status'] for r in rs})}", flush=True)

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump({"checked_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "channels": summary}, f, ensure_ascii=False, indent=1)
    good = [k for k, v in summary.items() if v["可用"].split("/")[0] != "0"]
    print("\n可用通道:", good or "无")


if __name__ == "__main__":
    main()
