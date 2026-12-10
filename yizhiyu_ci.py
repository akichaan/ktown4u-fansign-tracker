#!/usr/bin/env python3
"""
yizhiyu(一直娱 withfans)抓取器 —— 框架第7个平台【库存型】
====================================================================
一直娱官网 Web 客户端用的公开商品详情接口(与官方 Web 端同样的签名方式):
  POST https://www.withfans.com/aidouapi/appProduct/details
       form: securityProductId, P=web_pop, V, sv, clientDevice, FKEY,
             signTime, sign(md5 签名,Web 客户端内置的公开签名规则)
  -> datas.surplus_no(剩余库存,真实数值)
     datas.sale_no 是字符串且另有 sales_secret 标记 —— 销量被官方隐藏
     (页面显示 "Sold / Privacy"),所以只能走库存路线。

【形态】
  商品详情里没有成员/选项列表:一个商品(securityProductId)就是一个
  可购买单位。成员别追踪 = 每个成员单独登记一个商品(ヨントン等成员商品
  本来就是分开的商品),label 在配置里写。
  本模块与既有的个别在库监控(单独 cron)无关,是独立的整合模块。

【库存型契约】(同 fanme)
  估算已售 = cap − surplus_no,cap = 见过的最大剩余库存
  (state: data/yizhiyu_state.json)。中途开始追踪偏低、补货抬 cap,同上。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/yizhiyu_index.json。
配置:track_config.json 的 "yizhiyu" 段(手动登记 securityProductId)。
代理:YIZHIYU_PROXY(默认直连)。
注意:withfans 从部分机房 IP 访问时 TLS 握手不稳定(超时/断流),
模块内已带 2 次重试;GitHub Actions 上若持续失败,再考虑代理。
"""
import csv
import hashlib
import json
import os
import ssl
import time
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

try:
    import pending as _pending   # 断链缓冲(记账);单独运行时没有也不影响
except Exception:
    _pending = None

BJ = timezone(timedelta(hours=8))
DATADIR = "data"
STATE = os.path.join(DATADIR, "yizhiyu_state.json")
API_URL = "https://www.withfans.com/aidouapi/appProduct/details"
UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15"
# 官方 Web 客户端内置的签名密钥(随网页 JS 公开下发,非个人凭证)
SIGN_SECRET = "WcHcHL43l9lzTl0eb2cDwakeQ8AtmbyBxeeY61TJvGI="
os.makedirs(DATADIR, exist_ok=True)
_CTX = ssl.create_default_context()
try:
    import certifi
    _CTX = ssl.create_default_context(cafile=certifi.where())
except Exception:
    pass

_PROXY = (os.environ.get("YIZHIYU_PROXY") or "").strip()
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


def fetch_product(product_id):
    """抓一个商品详情,返回 datas dict。失败重试 3 次后抛异常。
    (withfans 对机房 IP 的连接时有抖动,既有实测约 2 成失败,靠重试+下一轮补抓。)"""
    last_err = None
    for _ in range(3):
        try:
            params = {
                "securityProductId": product_id,
                "P": "web_pop",
                "V": "4.2.19",
                "sv": "2",
                "clientDevice": UA,
                "FKEY": str(uuid.uuid4()),
                "signTime": str(int(time.time() * 1000) + 8 * 3600 * 1000),
            }
            kv = sorted(f"{k}={v}" for k, v in params.items())
            params["sign"] = hashlib.md5(("&".join(kv) + SIGN_SECRET).encode()).hexdigest()
            req = urllib.request.Request(
                API_URL, data=urllib.parse.urlencode(params).encode(),
                headers={"Content-Type": "application/x-www-form-urlencoded",
                         "User-Agent": UA,
                         # withfans 服务器对 urllib 默认连接易断流,显式 identity+close 更稳
                         "Accept-Encoding": "identity",
                         "Connection": "close"}, method="POST")
            with _OPENER.open(req, timeout=60) as r:
                resp = json.loads(r.read().decode("utf-8"))
            if resp.get("resultCode") != "01":
                raise RuntimeError(f"resultCode={resp.get('resultCode')} msg={resp.get('msg')}")
            return resp.get("datas") or {}
        except Exception as e:
            last_err = e
            time.sleep(5)
    raise last_err


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}(抓不到的商品跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_product(p["productId"])
        except Exception as e:
            print(f"  yizhiyu {p.get('label')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, datas in ex.map(_fetch, products):
            if datas is None:
                continue
            surplus = datas.get("surplus_no")
            if not isinstance(surplus, (int, float)):
                continue
            key = str(p["productId"])
            cap = max(state.get(key, 0), int(surplus))
            state[key] = cap
            member = p.get("label") or key
            out[member] = out.get(member, 0) + max(0, cap - int(surplus))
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "yizhiyu",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "yizhiyu",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("yizhiyu", {}).get("events", [])


def main():
    events = load_events()
    print(f"[yizhiyu] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "yizhiyu", "name": "Yizhiyu (一直娱 withfans)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "yizhiyu_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("yizhiyu 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
