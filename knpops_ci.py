#!/usr/bin/env python3
"""
knpops(KnPOPS, knpops.com)抓取器 —— 库存型
====================================================================
商品页(?pn=product.view&pcode=<pcode>)の数量変更時に呼ばれる公開AJAX:
  POST http://www.knpops.com/program/_pro.php
  data: _mode=get_pstock, pcode=<pcode>
応答は在庫数のテキストのみ(ログイン不要、2026-12-14実測)。
httpsは接続が切れることがあるため http を使う(実測でhttpのみ安定)。

成员別はオプションではなく商品別(pcode別)に分かれる。
估算已售 = cap − 当前库存,cap = 追踪以来见过的最大库存
(state 文件 data/knpops_state.json 保存)。
追踪中途开始的活动估算会系统性偏低;商家补货会抬高 cap。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/knpops_index.json。
配置:track_config.json の "knpops" 段(手动登记 pcode と label)。
代理:KNOPS_PROXY(默认直连)。
"""
import csv
import json
import os
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

try:
    import pending as _pending
except Exception:
    _pending = None

BJ = timezone(timedelta(hours=8))
DATADIR = "data"
STATE = os.path.join(DATADIR, "knpops_state.json")
BASE = "http://www.knpops.com"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0",
    "Accept": "text/plain,*/*",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
    "Referer": BASE + "/",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
os.makedirs(DATADIR, exist_ok=True)

_PROXY = (os.environ.get("KNOPS_PROXY") or "").strip()
if _PROXY:
    _OPENER = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": _PROXY, "https": _PROXY}))
else:
    _OPENER = urllib.request.build_opener()


def load_json(p, d):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def fetch_stock(pcode):
    """get_pstock を叩いて在庫数(int)を返す。数字でなければ例外。"""
    data = urllib.parse.urlencode(
        {"_mode": "get_pstock", "pcode": pcode}).encode()
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(
                BASE + "/program/_pro.php", data=data, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                body = r.read().decode("utf-8", "ignore").strip()
            return int(float(body))
        except Exception as e:
            last_err = e
            time.sleep(3)
    raise last_err


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_stock(p["pcode"])
        except Exception as e:
            print(f"  knpops {p.get('pcode')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, stock in ex.map(_fetch, products):
            if stock is None:
                continue
            key = p["pcode"]
            cap = max(state.get(key, 0), stock)
            state[key] = cap
            label = p.get("label") or key
            out[label] = out.get(label, 0) + max(0, cap - stock)
    return out


def last_sales(path):
    prev = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                try:
                    prev[row["member"]] = int(float(row["sales"]))
                except (TypeError, ValueError, KeyError):
                    pass
    return prev


def poll_event(ev, state):
    eid = ev["id"]
    path = os.path.join(DATADIR, f"track_{eid}.csv")
    prev = last_sales(path)
    ts = datetime.now(BJ).isoformat(timespec="seconds")
    new = not os.path.exists(path) or os.path.getsize(path) == 0
    agg = fetch_agg(ev, state)
    rows, total = [], 0
    for member, sold in agg.items():
        last = prev.get(member)
        rows.append({"time": ts, "member": member, "sales": sold,
                     "delta": "" if last is None else sold - last})
        total += sold
    if rows:
        with open(path, "a", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["time", "member", "sales", "delta"])
            for r in rows:
                w.writerow([r["time"], r["member"], r["sales"], r["delta"]])
                if _pending:
                    _pending.add(path, [r["time"], r["member"], r["sales"], r["delta"]])
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "knpops",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "knpops",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("knpops", {}).get("events", [])


def main():
    events = load_events()
    print(f"[knpops] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "knpops", "name": "KnPOPS (knpops.com)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "knpops_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("knpops 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
