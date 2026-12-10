#!/usr/bin/env python3
"""
novera(NOVERA Shop, shop.novera.town)抓取器 —— 框架第8个平台【库存型】
====================================================================
NOVERA Shop 是 Next.js 店面,商品页(/products/<id>)无需登录,
页内 RSC 流(self.__next_f.push)里嵌着完整的商品 JSON 对象:
  stockQuantity        商品级剩余库存(数字;不存在/为 null 时取不到)
  maxPurchaseCount     1 次下单的购买上限 —— 是上限不是库存,不要混用
  optionCombinations[] 选项组合数组,每项有 optionName(成员名等)+ stock(该组合库存)
  isSelling / purchasable  销售状态(已结束的活动商品页仍在、字段也还在)

本模块只用库存推定销量(同 starriver / musicart 的库存型契约):
  估算已售 = cap − 当前库存,cap = 追踪以来见过的最大库存
  (state 文件 data/novera_state.json 保存)。
  追踪中途开始的活动估算会系统性偏低;商家补货会抬高 cap —— 库存型的固有限制。

【成员分离与共享池】
  optionCombinations 非空时按组合拆分(成员选择式的回,组合名就是成员名)。
  但若全部组合的库存完全一致,高度怀疑共享池(同一库存被多组合引用),
  整商品回退为一行(避免同一池子重复计数),与 starriver 的处理一致。
  组合为空时用商品级 stockQuantity 一行。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/novera_index.json。
配置:track_config.json 的 "novera" 段(手动登记 productId;商品页 URL 的数字)。
代理:NOVERA_PROXY(默认直连)。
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
STATE = os.path.join(DATADIR, "novera_state.json")
BASE = "https://shop.novera.town"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,*/*",
    "Accept-Language": "ko,en;q=0.9",
    "Referer": BASE + "/",
    # 该站连接常被中途切断(IncompleteRead),显式 identity+close 可减少发生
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

_PROXY = (os.environ.get("NOVERA_PROXY") or "").strip()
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
    """商品页 ~200KB 且 RSC 商品对象在页面后段,截断的残页没有用:
    优先拿带 </html> 的完整页;多次重试后仍不完整时,
    只接受含 stockQuantity 的最长残页,否则抛错等下一轮。"""
    last_err, best = None, ""
    for _ in range(5):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                body = r.read().decode("utf-8", "ignore")
            if "</html>" in body:
                return body
            if len(body) > len(best):
                best = body
        except Exception as e:
            last_err = e
            partial = getattr(e, "partial", None)
            if partial:
                text = partial.decode("utf-8", "ignore") if isinstance(partial, bytes) else ""
                if len(text) > len(best):
                    best = text
            time.sleep(2)
    if "stockQuantity" in best or "optionCombinations" in best:
        return best
    raise last_err or RuntimeError("novera: incomplete page")


def _rsc_text(html):
    """把 self.__next_f.push([1,"..."]) 的字符串块解码后拼起来,
    得到接近原始 JSON 的文本(商品对象就在其中)。"""
    parts = re.findall(r'self\.__next_f\.push\(\[1,"((?:[^"\\]|\\.)*)"\]\)', html)
    out = []
    for s in parts:
        try:
            out.append(json.loads('"' + s + '"'))
        except Exception:
            out.append(s)
    return "\n".join(out)


def _extract_array(txt, key):
    """从 RSC 文本里按括号配平取出 "<key>":[...] 的数组并 json 解析。"""
    m = re.search(r'"' + re.escape(key) + r'"\s*:\s*\[', txt)
    if not m:
        return None
    i = m.end() - 1
    depth, j = 0, i
    while j < len(txt):
        if txt[j] == "[":
            depth += 1
        elif txt[j] == "]":
            depth -= 1
            if depth == 0:
                break
        j += 1
    try:
        return json.loads(txt[i:j + 1])
    except Exception:
        return None


def fetch_product(product_id):
    """抓一个商品页,返回 (title, 商品级库存 or None, 组合列表)。
    组合列表元素:{id, optionName, stock};取不到的字段为 None/[]。"""
    html = _get(f"{BASE}/products/{product_id}")
    m = re.search(r"<title>([^<]*)</title>", html)
    title = (m.group(1) if m else "").strip()
    txt = _rsc_text(html)
    ms = re.search(r'"stockQuantity"\s*:\s*(\d+)', txt)
    stock = int(ms.group(1)) if ms else None
    combos = []
    for c in _extract_array(txt, "optionCombinations") or []:
        if isinstance(c, dict) and isinstance(c.get("stock"), (int, float)):
            combos.append({"id": c.get("id"),
                           "optionName": (c.get("optionName") or "").strip(),
                           "stock": int(c["stock"])})
    return title, stock, combos


def product_sales(data, state, product_id, fallback_label):
    """把一个商品的库存换算成 {label: 估算已售},同时更新 state 的 cap。
    data = fetch_product 的返回元组。"""
    _title, stock, combos = data
    if len(combos) > 1:
        stocks = [c["stock"] for c in combos]
        if len(set(stocks)) > 1:
            # 组合库存互不相同 -> 真分池,按组合(成员)拆分
            out = {}
            for c in combos:
                key = f"{product_id}:{c['id']}"
                cap = max(state.get(key, 0), c["stock"])
                state[key] = cap
                name = c["optionName"] or str(c["id"])
                out[name] = out.get(name, 0) + max(0, cap - c["stock"])
            return out
        # 全部组合库存完全一致 -> 疑似共享池,整商品回退一行
        cur = stocks[0]
        key = f"{product_id}:shared"
        cap = max(state.get(key, 0), cur)
        state[key] = cap
        return {fallback_label or str(product_id): max(0, cap - cur)}
    if len(combos) == 1:
        cur = combos[0]["stock"]
        key = f"{product_id}:{combos[0]['id']}"
        name = combos[0]["optionName"] or fallback_label or str(product_id)
        cap = max(state.get(key, 0), cur)
        state[key] = cap
        return {name: max(0, cap - cur)}
    if stock is None:
        return {}
    key = f"{product_id}:*"
    cap = max(state.get(key, 0), stock)
    state[key] = cap
    return {fallback_label or str(product_id): max(0, cap - stock)}


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}(抓不到的商品跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_product(p["productId"])
        except Exception as e:
            print(f"  novera {p.get('productId')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if data is None:
                continue
            sold_map = product_sales(data, state, p["productId"],
                                     p.get("label") or ev.get("groupLabel"))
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "novera",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "novera",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("novera", {}).get("events", [])


def main():
    events = load_events()
    print(f"[novera] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "novera", "name": "NOVERA (shop.novera.town)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "novera_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("novera 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
