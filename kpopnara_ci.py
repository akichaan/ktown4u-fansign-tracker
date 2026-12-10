#!/usr/bin/env python3
"""
kpopnara(KPOP NARA, shop.kpopnara.com)抓取器 —— 框架第10个平台【库存型】
====================================================================
KPOP NARA 是 Shopify 店面。Shopify 标准公开 JSON(.js/.json)里没有库存数,
但商品页 HTML 里嵌着在库アプリ(Restock Rocket)的设定对象:
  variantsInventoryQuantity = { <variantId>: <数量 or null>, ... }
  variantsInventoryPolicy   = { <variantId>: "deny" / "continue", ... }
数量为 null 的バリアント是取不到(アプリ側で未計測) -> 跳过该バリアント;
全部 null 的商品は行を作らない。

本模块用库存推定销量(库存型契约,同 starriver / musicart):
  估算已售 = cap − 当前库存,cap 按 variantId 保存于
  data/kpopnara_state.json。追踪中途开始会偏低;补货会抬高 cap。
  policy="deny" でも注文が在庫を割り込むと数量がマイナスになり得るが,
  cap 方式のまま扱う(初回は cap=現在値 で 0 から始まる)。

【行の分け方】
  メンバー別バリアントは存在しない(バージョン別まで)。
  既定は全バリアント合算で商品1行(label)。config の products[].variants に
  {id, label} を書いた場合だけバリアント別行に分ける。

【注意】Shopify は自動アクセスに 429(Too Many Requests)を返しやすい。
取得失敗した商品はその輪だけ跳过され、次輪で再試行される。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/kpopnara_index.json。
配置:track_config.json 的 "kpopnara" 段(手动登记 handle = 商品 URL
/products/ 后面的部分)。代理:KPOPNARA_PROXY(默认直连)。
"""
import csv
import json
import os
import re
import ssl
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

try:
    import pending as _pending   # 断链缓冲(记账);单独运行时没有也不影响
except Exception:
    _pending = None

BJ = timezone(timedelta(hours=8))
DATADIR = "data"
STATE = os.path.join(DATADIR, "kpopnara_state.json")
BASE = "https://shop.kpopnara.com"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": BASE + "/",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
os.makedirs(DATADIR, exist_ok=True)
_CTX = ssl.create_default_context()
try:
    import certifi
    _CTX = ssl.create_default_context(cafile=certifi.where())
except Exception:
    pass

_PROXY = (os.environ.get("KPOPNARA_PROXY") or "").strip()
if _PROXY:
    _OPENER = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": _PROXY, "https": _PROXY}),
        urllib.request.HTTPSHandler(context=_CTX))
else:
    _OPENER = urllib.request.build_opener(urllib.request.HTTPSHandler(context=_CTX))


def load_json(p, d):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def _get(url):
    """偶发连接中断/429 时带 3 次重试(间隔稍长,避开 Shopify 的限流)。"""
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                return r.read().decode("utf-8", "ignore")
        except Exception as e:
            last_err = e
            time.sleep(3)
    raise last_err


# variantsInventoryQuantity の値はプレーンな数値か parseInt("123") 形式のどちらか
_PAIR_RE = re.compile(r'"?(\d{5,})"?\s*:\s*(?:parseInt\(\s*)?"?(-?\d+|null)"?\s*\)?')


def parse_inventory(html):
    """商品页 HTML から {variantId(str): 数量(int) or None} を取り出す。
    埋め込み自体が無い場合は空 dict。"""
    m = re.search(r'variantsInventoryQuantity\s*=\s*\{([^}]*)\}', html)
    if not m:
        return {}
    out = {}
    for vid, val in _PAIR_RE.findall(m.group(1)):
        out[vid] = None if val == "null" else int(val)
    return out


def fetch_product(handle):
    """抓一个商品页,返回 (title, {variantId: 数量 or None})。"""
    html = _get(f"{BASE}/products/{handle}")
    m = re.search(r"<title>([^<]*)</title>", html)
    title = (m.group(1) if m else "").strip()
    return title, parse_inventory(html)


def product_sales(inv, state, handle, p):
    """{variantId: 数量} を {label: 估算已售} に換算し cap を更新する。
    数量が null のバリアントは跳过。"""
    usable = {vid: q for vid, q in inv.items() if q is not None}
    if not usable:
        return {}
    variants = {str(v.get("id")): v.get("label") for v in p.get("variants", [])}
    out = {}
    for vid, cur in usable.items():
        key = f"{handle}:{vid}"
        cap = max(state.get(key, cur), cur)
        state[key] = cap
        sold = max(0, cap - cur)
        name = variants.get(vid) or (p.get("label") or handle)
        out[name] = out.get(name, 0) + sold
    return out


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}(抓不到/全 null 的商品跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_product(p["handle"])
        except Exception as e:
            print(f"  kpopnara {p.get('handle')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if data is None:
                continue
            _title, inv = data
            if not inv:
                print(f"  kpopnara {p.get('handle')}: variantsInventoryQuantity 未找到,跳过")
                continue
            sold_map = product_sales(inv, state, p["handle"], p)
            for member, sold in sold_map.items():
                out[member] = out.get(member, 0) + sold
    return out


# ---------- 追踪 ----------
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "kpopnara",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "kpopnara",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("kpopnara", {}).get("events", [])


def main():
    events = load_events()
    print(f"[kpopnara] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "kpopnara", "name": "KPOP NARA (shop.kpopnara.com)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "kpopnara_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("kpopnara 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
