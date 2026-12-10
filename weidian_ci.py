#!/usr/bin/env python3
"""
weidian(微店)抓取器 —— 框架第9个平台【销量型优先 + 库存型兜底】
====================================================================
微店店铺前台用的 thor API 无需登录即可调用(param 为 JSON 的 GET):
  GET thor.weidian.com/ares/shop.getItemsInShop/1.0
      ?param={"shopId":"<店铺id>","pageNum":n,"pageSize":30}
      -> result.shopItems.items[],每商品含:
         buyNum(累计销量,直接值)、itemStock(商品库存)、
         itemSkuList[](每 SKU 有 title / stock / sold)
  GET thor.weidian.com/detail/getItemInfo/1.0
      ?param={"vitemId":"<商品id>","offerId":"","discountId":"","from":"h5","lang":""}
      -> result.default_model.item_info{ item_name, stock(商品级库存) }
         + default_model.sku_properties.sku{ skuId: {title, stock} }
         (详情接口没有销量字段,只有库存)

【两条路线】
  1) 商品还在店铺列表里 -> 用销量字段(buyNum / SKU 的 sold),是平台直给的
     累计销量,sales 列即真实值,不需要 cap 推定。
  2) 商品已下架/不在列表里(签售活动结束下架很常见)-> 用详情接口的库存,
     走库存型推定:估算已售 = cap − 当前库存(state: data/weidian_state.json)。
     注意:同一商品中途从路线1掉到路线2时,数字口径会切换、出现跳变,
     读数时要留意(应募期间内商品一般都在列表里,切换多发生在活动结束后)。

【成员分离】
  SKU 标题即选项名(成员名/版本名)。itemSkuList 有多个 SKU 时默认按 SKU 拆分,
  每行用 SKU 的 sold;配置 "splitBySku": false 时只用商品级 buyNum 一行。
  详情兜底路线同理:多 SKU 按 SKU 库存拆分;全部 SKU 库存完全一致时
  疑似共享池,整商品回退一行(与 starriver 的处理一致)。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/weidian_index.json。
配置:track_config.json 的 "weidian" 段(手动登记 shopId + itemId;
itemId 是商品页 URL 的 itemID,shopId 是店铺子域名 shop<数字> 的数字部分)。
代理:WEIDIAN_PROXY(默认直连)。
"""
import csv
import json
import os
import ssl
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

try:
    import pending as _pending   # 断链缓冲(记账);单独运行时没有也不影响
except Exception:
    _pending = None

BJ = timezone(timedelta(hours=8))
DATADIR = "data"
STATE = os.path.join(DATADIR, "weidian_state.json")
THOR = "https://thor.weidian.com"
HDRS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
                  "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
                  "Mobile/15E148 Safari/604.1",
    "Accept": "application/json, text/plain, */*",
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

_PROXY = (os.environ.get("WEIDIAN_PROXY") or "").strip()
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


def _thor(path, param):
    """thor API 通用调用:GET + param(JSON),带 3 次重试;status.code!=0 视为失败。"""
    url = THOR + path + "?param=" + urllib.parse.quote(json.dumps(param))
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                d = json.loads(r.read().decode("utf-8", "ignore"))
            code = (d.get("status") or {}).get("code")
            if code != 0:
                raise RuntimeError(f"{path} code={code}")
            return d.get("result") or {}
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise last_err


def fetch_shop_items(shop_id, max_pages=10, page_size=30):
    """拉店铺全部商品列表,返回 {itemId(str): item dict}。"""
    out = {}
    for page in range(1, max_pages + 1):
        res = _thor("/ares/shop.getItemsInShop/1.0",
                    {"shopId": str(shop_id), "pageNum": page, "pageSize": page_size})
        items = ((res.get("shopItems") or {}).get("items")) or []
        for it in items:
            if it.get("itemId") is not None:
                out[str(it["itemId"])] = it
        if len(items) < page_size:
            break
    return out


def fetch_item_detail(item_id):
    """详情兜底:返回 (商品级库存 or None, [{id, title, stock}])。"""
    res = _thor("/detail/getItemInfo/1.0",
                {"vitemId": str(item_id), "offerId": "", "discountId": "",
                 "from": "h5", "lang": ""})
    dm = res.get("default_model") or {}
    info = dm.get("item_info") or {}
    stock = info.get("stock")
    stock = int(stock) if isinstance(stock, (int, float)) else None
    skus = []
    sku_map = ((dm.get("sku_properties") or {}).get("sku")) or {}
    for sid, s in sku_map.items():
        if isinstance(s, dict) and isinstance(s.get("stock"), (int, float)):
            skus.append({"id": sid, "title": (s.get("title") or "").strip(),
                         "stock": int(s["stock"])})
    return stock, skus


def _num(v):
    return int(v) if isinstance(v, (int, float)) else None


def item_sales_from_list(item, p, state):
    """路线1(销量直给):返回 {label: 累计销量}。state 不用(保持签名一致)。"""
    label = p.get("label") or str(p.get("itemId"))
    skus = [s for s in (item.get("itemSkuList") or []) if isinstance(s, dict)]
    sold_skus = [s for s in skus if _num(s.get("sold")) is not None]
    if p.get("splitBySku", True) and len(sold_skus) > 1:
        out = {}
        for s in sold_skus:
            name = (s.get("title") or "").strip() or str(s.get("id"))
            out[name] = out.get(name, 0) + _num(s["sold"])
        return out
    buy = _num(item.get("buyNum"))
    if buy is not None:
        return {label: buy}
    if sold_skus:   # buyNum 缺失时退而求其次:SKU sold 合计
        return {label: sum(_num(s["sold"]) for s in sold_skus)}
    return {}


def item_sales_from_detail(item_id, p, state):
    """路线2(库存推定):返回 {label: 估算已售},cap 存 state。"""
    label = p.get("label") or str(item_id)
    stock, skus = fetch_item_detail(item_id)
    if p.get("splitBySku", True) and len(skus) > 1:
        stocks = [s["stock"] for s in skus]
        if len(set(stocks)) > 1:
            out = {}
            for s in skus:
                key = f"{item_id}:{s['id']}"
                cap = max(state.get(key, 0), s["stock"])
                state[key] = cap
                name = s["title"] or str(s["id"])
                out[name] = out.get(name, 0) + max(0, cap - s["stock"])
            return out
        cur = stocks[0]   # 全 SKU 库存一致 -> 疑似共享池,回退一行
        key = f"{item_id}:shared"
        cap = max(state.get(key, 0), cur)
        state[key] = cap
        return {label: max(0, cap - cur)}
    if len(skus) == 1:
        cur = skus[0]["stock"]
        key = f"{item_id}:{skus[0]['id']}"
        name = skus[0]["title"] or label
        cap = max(state.get(key, 0), cur)
        state[key] = cap
        return {name: max(0, cap - cur)}
    if stock is None:
        return {}
    key = f"{item_id}:*"
    cap = max(state.get(key, 0), stock)
    state[key] = cap
    return {label: max(0, cap - stock)}


def fetch_agg(ev, state):
    """契约函数:返回 {label: 销量(直给)或估算已售(库存推定)}(取不到的商品跳过)。"""
    products = ev.get("products", [])
    # 同一店铺的列表每轮只拉一次
    shop_cache = {}
    for p in products:
        sid = str(p.get("shopId") or "")
        if sid and sid not in shop_cache:
            try:
                shop_cache[sid] = fetch_shop_items(sid)
            except Exception as e:
                print(f"  weidian 店铺 {sid} 列表抓取失败: {e}")
                shop_cache[sid] = {}

    def _fetch(p):
        item_id = str(p.get("itemId"))
        item = shop_cache.get(str(p.get("shopId") or ""), {}).get(item_id)
        try:
            if item is not None:
                return p, item_sales_from_list(item, p, state)
            return p, item_sales_from_detail(item_id, p, state)
        except Exception as e:
            print(f"  weidian {item_id} 抓取失败: {e}")
            return p, {}

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, sold_map in ex.map(_fetch, products):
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "weidian",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "weidian",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("weidian", {}).get("events", [])


def main():
    events = load_events()
    print(f"[weidian] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "weidian", "name": "Weidian (微店)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "weidian_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("weidian 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
