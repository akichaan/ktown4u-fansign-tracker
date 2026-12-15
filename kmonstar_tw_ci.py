#!/usr/bin/env python3
"""
kmonstar台湾版(K-MONSTAR, kmonstar.com.tw / Cyberbiz)抓取器 —— 销量型
====================================================================
商品JSON(ログイン不要、2026-12-14実測):
  GET https://www.kmonstar.com.tw/products/<handle>.json
バリアントごとに inventory_quantity があり、イベント商品では
初期在庫0から売れた分だけマイナスになる形(通常商品はプラス在庫)。
商品単位の total_sold もある。
  估算已售(バリアント別) = max(0, -inventory_quantity)
成员別はバリアントの option1 / title 先頭部分で分かれる。

注意: 台湾オンライン分の反映かどうかは未確定。数字が動かない回もあり、
その場合は「台湾分未発生/反映遅れ/別経路集計」の判別材料として記録する。

产出 data/track_<事件id>.csv(time, member, sales, delta)
     + data/kmonstar_tw_index.json。
配置:track_config.json の "kmonstarTw" 段(handle と label)。
代理:KMONSTAR_TW_PROXY(默认直连)。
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
BASE = "https://www.kmonstar.com.tw"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0",
    "Accept": "application/json,*/*",
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
    "Referer": BASE + "/",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
os.makedirs(DATADIR, exist_ok=True)

_PROXY = (os.environ.get("KMONSTAR_TW_PROXY") or "").strip()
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


def fetch_product(handle, base=None, path=None):
    url = (base or BASE) + (path or "/products/") + urllib.parse.quote(handle) + ".json"
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                return json.loads(r.read().decode("utf-8", "ignore"))
        except Exception as e:
            last_err = e
            time.sleep(3)
    raise last_err


def variant_label(v):
    raw = (v.get("option1") or v.get("title") or "").strip()
    return raw.split("/")[0].strip() or str(v.get("id"))


def fetch_agg(ev):
    """契约函数:返回 {label: 估算已售}。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_product(p["handle"], p.get("base"), p.get("path"))
        except Exception as e:
            print(f"  kmonstar_tw {p.get('handle')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if not data:
                continue
            variants = data.get("variants") or []
            if len(variants) <= 1:
                label = p.get("label") or data.get("title") or p["handle"]
                sold = data.get("total_sold")
                if not isinstance(sold, (int, float)):
                    inv = (variants[0].get("inventory_quantity")
                           if variants else 0) or 0
                    sold = max(0, -inv)
                out[label] = out.get(label, 0) + int(sold)
            else:
                for v in variants:
                    inv = v.get("inventory_quantity") or 0
                    label = variant_label(v)
                    out[label] = out.get(label, 0) + max(0, -int(inv))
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


def poll_event(ev):
    eid = ev["id"]
    path = os.path.join(DATADIR, f"track_{eid}.csv")
    prev = last_sales(path)
    ts = datetime.now(BJ).isoformat(timespec="seconds")
    new = not os.path.exists(path) or os.path.getsize(path) == 0
    agg = fetch_agg(ev)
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
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "kmonstar_tw", "status": "live", "tracked": True,
            "total": total, "members": len(rows), "hasSummary": False}


def ended_entry(ev):
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "kmonstar_tw", "status": "ended", "tracked": False,
            "total": sum(prev.values()), "members": len(prev),
            "hasSummary": False, "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("kmonstarTw", {}).get("events", [])


def main():
    events = load_events()
    print(f"[kmonstar_tw] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev)
               for ev in events]
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "kmonstar_tw",
                        "name": "K-MONSTAR TW (kmonstar.com.tw)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "kmonstar_tw_index.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print("kmonstar_tw 抓取完成:",
          [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
