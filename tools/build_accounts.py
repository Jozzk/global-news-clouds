#!/usr/bin/env python3
"""把「全球X账号整合表.xlsx」转成 accounts.json。

用法：
    python tools/build_accounts.py "/path/to/全球X账号整合表.xlsx" > accounts.json

表格列：序号 / 账号归属 / 账号主的简介 / 专注领域 / 账号地址
输出：[{"h": "BarackObama", "n": "贝拉克·奥巴马 / Barack Obama", "f": "政治、公民权利…"}, ...]
"""
import json
import re
import sys

import openpyxl


def build(path):
    ws = openpyxl.load_workbook(path, read_only=True, data_only=True)["X账号整合"]
    rows = list(ws.iter_rows(values_only=True))
    header = [str(c or "").strip() for c in rows[0]]
    idx = {name: header.index(name) for name in ("账号归属", "专注领域", "账号地址")}
    out, seen = [], set()
    for row in rows[1:]:
        url = str(row[idx["账号地址"]] or "").strip()
        m = re.match(r"https?://(?:www\.)?(?:x|twitter)\.com/([A-Za-z0-9_]{1,15})", url)
        if not m:
            continue
        handle = m.group(1)
        if handle.lower() in seen:
            continue
        seen.add(handle.lower())
        out.append({
            "h": handle,
            "n": str(row[idx["账号归属"]] or handle).strip(),
            "f": str(row[idx["专注领域"]] or "").strip(),
        })
    return out


if __name__ == "__main__":
    src = sys.argv[1] if len(sys.argv) > 1 else "全球X账号整合表.xlsx"
    json.dump(build(src), sys.stdout, ensure_ascii=False, separators=(",", ":"))
    sys.stdout.write("\n")
