#!/usr/bin/env python3
"""云端新闻采集器。

把 global_news_merged.py（原样保留，不做改动）当采集引擎调用，负责三件事：

1. 分档调度：realtime 模式只跑"头部 + GDELT 全球事件流"，保证 10 分钟级更新；
   tail 模式把长尾按分片轮转，几小时内滚完全量。
2. 并发模型：每个源各自新建一个 Fetcher，绕开"同一主机串行"的锁，
   否则几千个 Google News 源会排成一队。同时按主机限并发，避免打爆对方。
3. 增量合并：结果与上一轮快照合并去重，保留 48 小时，标记 is_new。

用法：
    python3 collect.py --mode realtime
    python3 collect.py --mode tail --shard 2 --shards 6
    python3 collect.py --mode full --limit 50        # 本地试跑
"""

import argparse
import importlib.util
import json
import sys
import threading
import time
import re
import zlib
from email.utils import parsedate_to_datetime
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ENGINE = HERE / 'global_news_merged.py'

# realtime 模式覆盖的国家：脚本里定义的 20 个重点国家
REALTIME_COUNTRIES = ['US', 'CA', 'BR', 'AR', 'GB', 'FR', 'DE', 'UA', 'TR', 'EG',
                      'NG', 'KE', 'ZA', 'IN', 'CN', 'JP', 'KR', 'ID', 'AU', 'NZ']

# 单主机并发上限：GDELT 官方要求每 5 秒一次；Google 站点适度放慢，避免被限流。
HOST_LIMITS = {'api.gdeltproject.org': 1, 'news.google.com': 4,
               'trends.google.com': 2, 'feed2json.org': 4, 'api.rss2json.com': 2}
HOST_DELAY = {'api.gdeltproject.org': 5.0}

# 输出字段白名单（原始行有 40 多个字段，全量写出去会让 JSON 膨胀到十几 MB）
SLIM_FIELDS = ['article_id', 'title', 'url', 'canonical_url', 'publisher', 'published_utc',
               'age_hours', 'freshness_status', 'language', 'source_id', 'source_name', 'tier',
               'target_country_name', 'province', 'rank', 'summary', 'tier_priority',
               'first_seen_utc', 'last_seen_utc', 'is_new', 'time_source']


def load_engine():
    spec = importlib.util.spec_from_file_location('gn_engine', ENGINE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def host_of(url):
    try:
        return url.split('//', 1)[1].split('/', 1)[0].lower()
    except Exception:
        return ''


def plan(sources, mode, shard, shards, limit, geo_level=None):
    """按模式挑选本轮要抓的源。

    realtime = 大型媒体 + 精选 + GDELT 全球事件流 + 热榜 + 重点国家的 Google News/趋势
    tail     = 其余长尾，按 source_id 哈希分片轮转
    """
    geo_level = geo_level or {}
    head, tail = [], []
    for s in sources:
        tier = s.get('tier_priority', 9)
        sid = s.get('source_id', '')
        if mode == 'full':
            head.append(s)
            continue
        if tier in (1, 4, 5):
            head.append(s)
        elif sid.startswith('curated:'):
            head.append(s)                      # 人工精选查询，值得每轮都跑
        elif tier == 0:
            country_level = geo_level.get(s.get('target_id')) == 'country'
            if country_level and s.get('edition_country') in REALTIME_COUNTRIES:
                head.append(s)                  # Google News：只取国家级目标
            else:
                tail.append(s)
        elif tier == 6:
            if s.get('audience_country') in REALTIME_COUNTRIES:
                head.append(s)
            else:
                tail.append(s)
        else:
            tail.append(s)

    if mode == 'realtime':
        picked = head
    elif mode == 'tail':
        picked = [s for s in tail
                  if zlib.crc32(s['source_id'].encode()) % shards == shard % shards]
    else:
        picked = head

    picked.sort(key=lambda s: (s.get('tier_priority', 9), s['source_id']))
    return picked[:limit] if limit else picked


def collect(engine, sources, config, workers, host_concurrency, deadline_seconds,
            run_id):
    """线程池抓取。每个源一个独立 Fetcher，避免单主机锁串行化整轮。"""
    queue = list(sources)
    guard = threading.Lock()
    host_sems = {}
    items, stats, failures = [], Counter(), []
    started = time.monotonic()

    def sem_for(host):
        with guard:
            if host not in host_sems:
                limit = HOST_LIMITS.get(host, host_concurrency)
                host_sems[host] = threading.Semaphore(limit)
            return host_sems[host]

    def worker():
        while True:
            with guard:
                if not queue:
                    return
                if time.monotonic() - started > deadline_seconds:
                    stats['not_selected'] += len(queue)
                    queue.clear()
                    return
                s = queue.pop(0)
            host = host_of(s.get('url', ''))
            sem = sem_for(host)
            if not sem.acquire(timeout=180):
                with guard:
                    stats['timeout'] += 1
                    failures.append({'source_id': s['source_id'], 'status': 'timeout',
                                     'error': 'waited too long for host slot'})
                continue
            try:
                fetcher = engine.Fetcher(config)
                _kind, rows, status = engine.run_source_with_retry(
                    s, fetcher, config, TARGET_MAP, run_id)
            except Exception as exc:
                rows, status = [], {'status': 'error', 'error': repr(exc)[:200],
                                    'tier': s.get('tier_name', '')}
            finally:
                sem.release()
                pause = HOST_DELAY.get(host, 0)
                if pause:
                    time.sleep(pause)
            with guard:
                state = status.get('status', 'error')
                stats[state] += 1
                for row in rows:
                    row['tier'] = s.get('tier_name', '')
                    row['tier_priority'] = s.get('tier_priority', 9)
                    repair_time(row)
                items.extend(rows)
                if state not in ('ok', 'empty'):
                    failures.append({'source_id': s['source_id'], 'tier': s.get('tier_name', ''),
                                     'status': state,
                                     'error': str(status.get('error', ''))[:180]})

    if not sources:
        return items, stats, failures, 0.0

    threads = [threading.Thread(target=worker, daemon=True)
               for _ in range(min(workers, max(1, len(sources))))]
    for t in threads:
        t.start()
    # 硬看门狗：个别 socket 可能在对方不响应时挂死，超过预算就不等它，先出本轮快照。
    grace = deadline_seconds + 60
    for t in threads:
        t.join(max(0.0, grace - (time.monotonic() - started)))
    stragglers = [t for t in threads if t.is_alive()]
    if stragglers:
        stats['abandoned_stragglers'] = len(stragglers)
    return items, stats, failures, round(time.monotonic() - started, 1)


def repair_time(row):
    """补发布时间。

    网关经常把 pubDate 返回成无时区的裸时间（如 "2026-12-16 08:30:00"），引擎会判成
    timezone_unspecified 而丢掉时间戳。这里按 UTC 补上，解析不了就退回抓取时间，
    保证排序和时间窗筛选不会乱。
    """
    if row.get('published_utc'):
        return row
    raw = str(row.get('published_raw') or '').strip()
    when = None
    if raw:
        candidate = raw.replace('Z', '+00:00')
        try:                                     # ISO / 带空格 ISO
            when = datetime.fromisoformat(candidate)
        except Exception:
            try:                                 # RFC 822：Wed, 16 Dec 2026 08:30:00 GMT
                when = parsedate_to_datetime(raw)
            except Exception:
                when = None
        if when is None and re.fullmatch(r'\d{14}', raw):
            try:
                when = datetime.strptime(raw, '%Y%m%d%H%M%S')
            except Exception:
                when = None
        if when is None and re.fullmatch(r'\d{10}|\d{13}', raw):
            try:
                seconds = int(raw)
                when = datetime.fromtimestamp(seconds / 1000 if len(raw) == 13 else seconds,
                                              timezone.utc)
            except Exception:
                when = None
        if when is None:
            for fmt in ('%Y-%m-%d %H:%M:%S', '%Y/%m/%d %H:%M:%S', '%Y-%m-%d %H:%M',
                        '%d %b %Y %H:%M:%S', '%a, %d %b %Y %H:%M:%S'):
                try:
                    when = datetime.strptime(raw[:len(datetime.now().strftime(fmt)) + 6].strip(),
                                             fmt)
                    break
                except Exception:
                    continue
    if when is None:
        row['time_source'] = 'missing'
        return row
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    age = round((datetime.now(timezone.utc) - when).total_seconds() / 3600, 2)
    row['published_utc'] = when.astimezone(timezone.utc).isoformat(timespec='seconds')
    row['age_hours'] = age
    row['freshness_status'] = ('within_query_window' if -0.25 <= age <= 48
                               else 'future_timestamp' if age < -0.25
                               else 'older_than_query_window')
    row['time_source'] = 'raw_parsed'
    return row


def slim(item):
    """只保留看板和下游真正要用的字段，把单条从 ~1KB 压到 ~350B。"""
    out = {}
    if not item.get('publisher'):
        item = dict(item, publisher=item.get('source_name', ''))
    for key in SLIM_FIELDS:
        value = item.get(key)
        if value in ('', None, [], {}):
            continue
        if key == 'summary':
            value = str(value)[:140]
        out[key] = value
    return out


def keep(item, hours):
    """按发布时间（缺失则按抓取时间）判断是否还留在快照里。"""
    stamp = item.get('published_utc') or item.get('first_seen_utc') or item.get('fetched_utc')
    if not stamp:
        return False
    try:
        when = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
    except Exception:
        return False
    return datetime.now(timezone.utc) - when < timedelta(hours=hours)


def merge(path, fresh, hours, cap):
    """与上一轮快照合并：新条目 is_new=true，老条目保留 first_seen。"""
    old = []
    if path.exists():
        try:
            old = json.loads(path.read_text(encoding='utf-8')).get('items', [])
        except Exception:
            old = []

    now = utcnow()
    pooled = {}
    for item in fresh:
        key = item.get('article_id') or item.get('canonical_url') or item.get('title')
        pooled[key] = dict(item, first_seen_utc=now, last_seen_utc=now, is_new=True)
    new_count = 0
    for item in old:
        key = item.get('article_id') or item.get('canonical_url') or item.get('title')
        if key in pooled:
            fresh_row = pooled[key]
            merged = dict(item)                 # 以本轮抓到的字段为准
            merged.update({k: v for k, v in fresh_row.items() if v not in ('', None)})
            merged['first_seen_utc'] = item.get('first_seen_utc') or now
            merged['last_seen_utc'] = now
            merged['is_new'] = False
            pooled[key] = merged
        elif keep(item, hours):
            pooled[key] = dict(item, is_new=False)
        else:
            continue

    ordered = sorted(pooled.values(),
                     key=lambda x: (1 if x.get('published_utc') else 0,
                                    x.get('published_utc') or x.get('first_seen_utc') or '',
                                    x.get('article_id') or ''),
                     reverse=True)[:cap]
    return ordered, sum(1 for v in ordered if v.get('is_new'))


def main(argv=None):
    parser = argparse.ArgumentParser(description='云端新闻采集器')
    parser.add_argument('--mode', choices=['realtime', 'tail', 'full'], default='realtime')
    parser.add_argument('--shard', type=int, default=0, help='tail 模式：本片编号（从 0 开始）')
    parser.add_argument('--shards', type=int, default=6, help='tail 模式：总分片数')
    parser.add_argument('--workers', type=int, default=24, help='并发线程数')
    parser.add_argument('--host-concurrency', type=int, default=6,
                        help='同一主机允许的并发请求数（防打爆对方）')
    parser.add_argument('--source-timeout', type=float, default=20, help='单个源单次尝试的时间预算')
    parser.add_argument('--source-retries', type=int, default=1, help='超时后重试次数')
    parser.add_argument('--max-items', type=int, default=30, help='每个源最多取的条目数')
    parser.add_argument('--lookback', default='1d', help='查询窗口，如 1d / 12h')
    parser.add_argument('--deadline', type=float, default=840, help='整轮时间上限（秒）')
    parser.add_argument('--limit', type=int, default=0, help='只跑前 N 个源，用于本地试跑')
    parser.add_argument('--keep-hours', type=float, default=24, help='快照保留时长')
    parser.add_argument('--cap', type=int, default=3000, help='快照最大条目数')
    parser.add_argument('--out', default='', help='输出文件，默认 docs/<mode>.json')
    args = parser.parse_args(argv)

    engine = load_engine()
    config = dict(engine.DEFAULTS)
    config.update(workers=args.workers, source_timeout=args.source_timeout,
                  source_retries=args.source_retries, max_items=args.max_items,
                  lookback=args.lookback, direct_ok=True)

    global TARGET_MAP
    targets = engine.load_targets()
    TARGET_MAP = {t['target_id']: t for t in targets}
    sources = engine.build_sources(config, targets)
    for s in sources:
        s['tier_priority'], s['tier_name'] = engine.source_tier(s)

    picked = plan(sources, args.mode, args.shard, args.shards, args.limit,
                  {t['target_id']: t.get('geo_level') for t in targets})
    tiers = Counter(s['tier_name'] for s in picked)
    print(f'[plan] mode={args.mode} sources={len(picked)}/{len(sources)} '
          f'tiers={dict(tiers)}', flush=True)

    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    items, stats, failures, elapsed = collect(
        engine, picked, config, args.workers, args.host_concurrency,
        args.deadline, run_id)

    out_path = Path(args.out) if args.out else HERE / 'docs' / f'{args.mode}.json'
    out_path.parent.mkdir(parents=True, exist_ok=True)
    merged, new_count = merge(out_path, items, args.keep_hours, args.cap)

    ok = stats.get('ok', 0) + stats.get('empty', 0)
    document = {
        'schema': 1,
        'mode': args.mode,
        'shard': f'{args.shard}/{args.shards}' if args.mode == 'tail' else '',
        'generated_utc': utcnow(),
        'elapsed_seconds': elapsed,
        'sources_total': len(sources),
        'sources_planned': len(picked),
        'sources_ok': ok,
        'sources_failed': len(picked) - ok,
        'items': [slim(i) for i in merged],
        'item_count': len(merged),
        'new_items': new_count,
        'stats': dict(stats),
        'failures': failures[:60],
    }
    out_path.write_text(json.dumps(document, ensure_ascii=False, indent=1), encoding='utf-8')

    print(f'[done] {len(picked)} 源 ok={ok} 失败={len(picked) - ok} '
          f'本轮条目={len(items)} 快照={len(merged)} 新增={new_count} '
          f'耗时={elapsed}s -> {out_path}', flush=True)
    if failures:
        top = Counter(f['status'] for f in failures)
        print('[fail] ' + ', '.join(f'{k}={v}' for k, v in top.items()), flush=True)
    return 0


TARGET_MAP = {}

if __name__ == '__main__':
    sys.exit(main())
