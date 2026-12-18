#!/usr/bin/env python3
"""
musicart(뮤직아트, Makeshop)抓取器 —— 框架第6个平台【库存型】
====================================================================
musicart.kr 是 Makeshop 店面,商品页无需登录,页内 JS 直接写有:
  sto_real_stock:'1234'   该商品的真实剩余库存
  sto_unlimit:'N'         'Y' = 无限库存(不设库存上限) -> 无法用库存推销量
本模块只追踪 sto_unlimit='N' 的商品;遇到 'Y' 直接跳过并打印警告
(即"取不到就不启用",不会把无限库存误读成销量)。

【形态与限制】
  - 商品级库存:musicart 商品页不公开选项级库存(option_stock_display='NO'),
    所以每个商品一行,label 用配置里的名字(团体/版本名)。
  - 뮤직아트 的签售应募多为"期间内购买普通专辑商品即自动应募",
    要追的商品就是那张专辑商品本身;商品在应募期间内可追,
    应募结束后商品常被下架/删除(页面取不到 -> 该行自动跳过)。
  - 库存型通病:cap = 见过的最大库存(state: data/musicart_state.json),
    估算已售 = cap − 当前库存。中途开始追踪会偏低;商家补货会抬高 cap。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/musicart_index.json。
配置:track_config.json 的 "musicart" 段(手动登记 branduid;无自动发现,
因为签售应募商品就是普通专辑商品、标题里没有稳定可判的签售标记)。
代理:MUSICART_PROXY(默认直连)。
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
STATE = os.path.join(DATADIR, "musicart_state.json")
BASE = "https://musicart.kr"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,*/*",
    "Accept-Language": "ko,en;q=0.9",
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

_PROXY = (os.environ.get("MUSICART_PROXY") or "").strip()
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
    """偶发 IncompleteRead(连接被中途切断),带 3 次重试。"""
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                return r.read().decode("utf-8", "ignore")
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise last_err


def fetch_product(branduid):
    """抓一个商品页,返回 (title, 剩余库存 or None, 是否无限库存)。
    页面不存在/已删除时库存为 None。"""
    html = _get(f"{BASE}/shop/shopdetail.html?branduid={branduid}")
    m = re.search(r"<title>([^<]*)</title>", html)
    title = (m.group(1) if m else "").strip()
    mu = re.search(r"sto_unlimit\s*:\s*'([YN])'", html)
    unlimit = bool(mu and mu.group(1) == "Y")
    ms = re.search(r"sto_real_stock\s*:\s*'(\d+)'", html)
    if not ms:
        return title, None, unlimit
    return title, int(ms.group(1)), unlimit


GBASE = "https://en.musicart.kr"
GHDRS = dict(HDRS, Referer=GBASE + "/")


def fetch_global_product(pid):
    """グローバル版(en.musicart.kr)商品页: 埋め込み JS の sell_count(累計販売数)を返す。
    取れなければ None。"""
    req = urllib.request.Request(f"{GBASE}/Product/Detail/view/pid/{pid}", headers=GHDRS)
    last_err = None
    for _ in range(3):
        try:
            with _OPENER.open(req, timeout=30) as r:
                html = r.read().decode("utf-8", "ignore")
            break
        except Exception as e:
            last_err = e
            time.sleep(2)
    else:
        raise last_err
    m = re.search(r'"sell_count"\s*:\s*(\d+)', html)
    if not m:
        return None
    return int(m.group(1))


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}(取不到/无限库存的商品跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        if p.get("pid"):
            try:
                return p, ("", fetch_global_product(p["pid"]), False)
            except Exception as e:
                print(f"  musicart(global) {p.get('label')} 抓取失败: {e}")
                return p, ("", None, False)
        try:
            return p, fetch_product(p["branduid"])
        except Exception as e:
            print(f"  musicart {p.get('label')} 抓取失败: {e}")
            return p, ("", None, False)

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, (_title, stock, unlimit) in ex.map(_fetch, products):
            if stock is None:
                continue
            if p.get("pid"):
                member = p.get("label") or str(p["pid"])
                out[member] = out.get(member, 0) + stock
                continue
            if unlimit:
                print(f"  musicart {p.get('label')}: sto_unlimit=Y(无限库存),跳过不追踪")
                continue
            key = str(p["branduid"])
            cap = max(state.get(key, 0), stock)
            state[key] = cap
            member = p.get("label") or str(p["branduid"])
            out[member] = out.get(member, 0) + max(0, cap - stock)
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "musicart",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "musicart",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("musicart", {}).get("events", [])


def main():
    events = load_events()
    print(f"[musicart] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "musicart", "name": "MusicArt (musicart.kr)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "musicart_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("musicart 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
