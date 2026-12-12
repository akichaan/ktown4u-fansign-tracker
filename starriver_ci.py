#!/usr/bin/env python3
"""
starriver(星河集美 StarRiver)抓取器 —— 框架第5个平台【库存型】
====================================================================
StarRiver 官方 H5(h5.xinghejimei.com)的公开 API(mall-api.xinghejimei.cn),
无需登录/认证:
  POST /api/v2/goods/goods/detail     {"id": 商品id}
      -> data.stock(商品级库存,多为大额占位值)、data.skuList[](成员SKU)
         每 SKU 有 skuName(成员名)+ stock(该SKU剩余库存)
      -> data.isShowSalesNum:签售商品(goodsType=20)恒为 false,salesNum 恒 0
         —— 销量被官方刻意隐藏,只能走库存路线。
  POST /api/v2/activity/activity/list {"pageNum":n,"pageSize":m}  活动列表
  POST /api/v2/activity/activity/detail {"id": 活动id} -> data.goodsList[]

【库存型契约】(同 fanme 的做法)
  sales 列不是平台给的销量,而是推定值: 估算已售 = cap − 当前SKU库存,
  cap = 追踪开始以来见过的最大库存(state 文件 data/starriver_state.json 保存)。
  追踪中途开始的活动,cap 只是首次见到的库存,估算值会系统性偏低;
  补货(库存回升)会抬高 cap 并使估算归零附近重计 —— 这是库存型的固有限制。

【成员分离与共享池】
  一般按 SKU 分成员(同一活动的多个商品地址版本按成员名合并求和)。
  但若某商品全部 SKU 的库存完全一致,高度怀疑是共享池(同一库存被多SKU引用),
  此时不按成员拆分,整商品回退为一行(成员 = 商品 label / 团体),
  避免把同一池子重复计数 N 次。部分一致时无法区分,仍按 SKU 拆分。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/starriver_index.json。
配置:track_config.json 的 "starriver" 段(手动登记 goodsId 为主;
autoDiscover=true 时扫描活动列表自动发现签售活动,但地址版本合并等细节
仍建议手动登记)。代理:STARRIVER_PROXY(默认直连)。
"""
import csv
import json
import os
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
STATE = os.path.join(DATADIR, "starriver_state.json")
API = "https://mall-api.xinghejimei.cn"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Content-Type": "application/json",
    "Referer": "https://h5.xinghejimei.com/",
    "Origin": "https://h5.xinghejimei.com",
    # 该 CDN 对 urllib 默认连接会中途断流(IncompleteRead),显式 identity+close 可稳定读完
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

_PROXY = (os.environ.get("STARRIVER_PROXY") or "").strip()
if _PROXY:
    _OPENER = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": _PROXY, "https": _PROXY}),
        urllib.request.HTTPSHandler(context=_CTX))
else:
    _OPENER = urllib.request.build_opener(urllib.request.HTTPSHandler(context=_CTX))

FANSIGN_TYPE_KW = ("signing", "签售", "簽售", "video call", "영상통화", "粉丝见面", "签名会")


def load_json(p, d):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def _post(path, payload):
    """该 CDN 偶发中途断流(IncompleteRead),带 3 次重试。"""
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(API + path,
                                         data=json.dumps(payload).encode("utf-8"),
                                         headers=HDRS, method="POST")
            with _OPENER.open(req, timeout=30) as r:
                d = json.loads(r.read().decode("utf-8", "ignore"))
            if not d.get("success"):
                raise RuntimeError(f"{path} code={d.get('code')} msg={d.get('message')}")
            return d.get("data") or {}
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise last_err


def fetch_goods(goods_id):
    """抓一个商品详情,返回 data dict(含 stock / skuList / goodsName)。"""
    return _post("/api/v2/goods/goods/detail", {"id": str(goods_id)})


def goods_sales(data, state, goods_id, fallback_label):
    """把一个商品的库存换算成 {成员label: 估算已售},同时更新 state 的 cap。
    返回 (dict, 是否用了SKU拆分)。"""
    skus = [s for s in (data.get("skuList") or []) if isinstance(s.get("stock"), (int, float))]
    if len(skus) > 1:
        stocks = [int(s["stock"]) for s in skus]
        if len(set(stocks)) > 1:
            # SKU 库存互不相同 -> 真分池,按成员拆分
            out = {}
            for s in skus:
                key = f"{goods_id}:{s.get('id')}"
                cur = int(s["stock"])
                cap = max(state.get(key, 0), cur)
                state[key] = cap
                name = (s.get("skuName") or "").strip() or str(s.get("id"))
                out[name] = out.get(name, 0) + max(0, cap - cur)
            return out, True
        # 全部 SKU 库存完全一致 -> 疑似共享池:池子的值就是那个共同的 SKU 库存,
        # 整商品回退一行(注意:不用商品级 stock,签售商品的商品级 stock 是大额占位值)
        cur = stocks[0]
        key = f"{goods_id}:shared"
        cap = max(state.get(key, 0), cur)
        state[key] = cap
        label = fallback_label or (data.get("goodsName") or str(goods_id))[:40]
        return {label: max(0, cap - cur)}, False
    if len(skus) == 1:
        cur = int(skus[0]["stock"])
        key = f"{goods_id}:{skus[0].get('id')}"
    elif isinstance(data.get("stock"), (int, float)):
        cur = int(data["stock"])
        key = f"{goods_id}:*"
    else:
        return {}, False
    cap = max(state.get(key, 0), cur)
    state[key] = cap
    label = fallback_label or (data.get("goodsName") or str(goods_id))[:40]
    return {label: max(0, cap - cur)}, False


def fetch_agg(ev, state):
    """契约函数:返回 {成员label: 估算已售(库存推定)}(抓不到的商品跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_goods(p["goodsId"])
        except Exception as e:
            print(f"  starriver {p.get('goodsId')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if data is None:
                continue
            sold_map, _split = goods_sales(data, state, p["goodsId"],
                                           p.get("label") or ev.get("groupLabel"))
            for member, sold in sold_map.items():
                out[member] = out.get(member, 0) + sold
    return out


# ---------- 自动发现(活动列表扫描;仅作辅助,默认关) ----------
def discover(max_pages=3, page_size=20):
    """契约函数:扫描活动列表,返回 config 格式的活动列表。"""
    events = []
    for page in range(1, max_pages + 1):
        try:
            data = _post("/api/v2/activity/activity/list",
                         {"pageNum": page, "pageSize": page_size})
        except Exception as e:
            print(f"starriver discover page={page} 失败: {e}")
            break
        recs = data.get("records") or data.get("list") or []
        if not recs:
            break
        for a in recs:
            if (a.get("activityStatusName") or "") == "end":
                # Keep recently ended activities for two more days so
                # post-deadline order reflection is still recorded.
                try:
                    end_dt = datetime.strptime(
                        (a.get("endTime") or "")[:19], "%Y-%m-%d %H:%M:%S"
                    ).replace(tzinfo=BJ)
                except ValueError:
                    continue
                if datetime.now(BJ) - end_dt > timedelta(days=2):
                    continue
            tname = (a.get("activityTypeName") or "")
            aname = (a.get("activityName") or "")
            if tname and not any(k in tname.lower() for k in FANSIGN_TYPE_KW):
                if not any(k in aname.lower() for k in ("signature", "signing", "签售")):
                    continue
            try:
                det = _post("/api/v2/activity/activity/detail", {"id": str(a["id"])})
            except Exception as e:
                print(f"starriver discover detail {a['id']} 失败: {e}")
                continue
            goods = [{"goodsId": str(g["id"])} for g in (det.get("goodsList") or [])]
            if not goods:
                continue
            events.append({
                "id": f"starriver_{a['id']}",
                "name": aname[:80],
                "products": goods,
                "end": (a.get("endTime") or "")[:16],
                "auto": True,
            })
    return events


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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "starriver",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "starriver",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    cfg = load_json("track_config.json", {}).get("starriver", {})
    events = list(cfg.get("events", []))
    if cfg.get("autoDiscover"):
        try:
            seen = {e["id"] for e in events}
            # Manual events use readable ids, auto events use activity ids,
            # so the same round can appear twice. Skip an auto event when
            # any of its goodsIds is already registered manually.
            manual_goods = {
                str(prod.get("goodsId"))
                for e in events
                for prod in e.get("products", [])
                if prod.get("goodsId") is not None
            }
            for ev in discover(int(cfg.get("discoverPages", 3))):
                goods = {str(prod.get("goodsId")) for prod in ev.get("products", [])}
                if ev["id"] not in seen and not (goods & manual_goods):
                    events.append(ev)
                    seen.add(ev["id"])
        except Exception as e:
            print("starriver discover 出错:", e)
    return events


def main():
    events = load_events()
    print(f"[starriver] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "starriver", "name": "StarRiver (星河集美)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "starriver_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("starriver 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
