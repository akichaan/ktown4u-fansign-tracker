#!/usr/bin/env python3
"""
beatroad(Beatroad, beatroad.co.kr)抓取器 —— 框架第11个平台【库存型】
====================================================================
Beatroad 是 Cafe24 店面,商品页无需登录:
  https://beatroad.co.kr/product/detail.html?product_no=<商品号>
页内嵌着 Cafe24 的选项库存对象(单引号 JS 字符串,需先反转义再 JSON 解析):
  var option_stock_data = '{"<选项组合代码>": {...}, ...}'
每个组合的字段:
  stock_number        该组合的剩余库存(数字)
  use_stock_original  原始选项是否启用库存管理("T"=启用;"F"的组合库存是
                      虚设/不管库存,直接跳过 —— Cafe24 系的常见形态)
  option_name         选项组名以 "#$%" 连接,如 "MEMBER.#$%배송일정#$%..."
  option_value_orginal 各组对应的值(与 option_name 同序),
                      MEMBER 组的值就是成员名

没有选项的普通商品(多数普通专辑)页里根本没有 option_stock_data -> 跳过。
无限库存/不管理库存的商品同样因为没有可用的组合而自动跳过。

本模块只用库存推定销量(同 starriver / musicart / novera 的库存型契约):
  估算已售 = cap − 当前库存,cap = 追踪以来见过的最大库存
  (state 文件 data/beatroad_state.json 保存)。
  追踪中途开始的活动估算会系统性偏低;商家补货会抬高 cap —— 库存型的固有限制。

【成员分离与共享池】
  MEMBER 选项按成员拆分。但若全部组合的库存完全一致,高度怀疑共享池
  (同一库存被多组合引用),整商品回退为一行(避免同一池子重复计数),
  与 starriver / novera 的处理一致。注意:活动刚开始时商家常给每个成员
  设相同的初始库存,这种情况下一开始会先出一行团体,等库存开始出现差异
  才切换成成员行(成员行的 cap 从切换时重新计,这是共享池判定的固有代价)。
  没有 MEMBER 选项的商品(例:团体签售)用商品级一行(label)。

【注意】beatroad.co.kr 偶尔会对自动访问返回 Cafe24 的机器人验证页
(cc-challenge,页面里没有 option_stock_data)。抓不到的商品该轮跳过、
下一轮重试,索引照常输出。GitHub Actions 的 IP 能否抓取未经验证,
首次云端运行即是正式确认(同 kpopnara 的处理)。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/beatroad_index.json。
配置:track_config.json 的 "beatroad" 段(手动登记 productNo;商品页 URL 的数字)。
代理:BEATROAD_PROXY(默认直连)。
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
STATE = os.path.join(DATADIR, "beatroad_state.json")
BASE = "https://beatroad.co.kr"
HDRS = {
    # 注意:UA 必须用这个短串。带 "(KHTML, like Gecko) ... Safari/537.36" 的
    # 完整 Chrome UA 会被 Cafe24 的机器人校验(Akamai)拦成验证页,已实测。
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0",
    "Accept": "text/html,*/*",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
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

_PROXY = (os.environ.get("BEATROAD_PROXY") or "").strip()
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
    """带 3 次重试;返回的是机器人验证页(cc-challenge)时视为失败抛出,
    等下一轮再试(不让模块崩)。"""
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                body = r.read().decode("utf-8", "ignore")
            if "cc-challenge" in body:
                raise RuntimeError("beatroad: bot challenge page")
            return body
        except Exception as e:
            last_err = e
            time.sleep(3)
    raise last_err


_JS_ESC_RE = re.compile(r"\\(u[0-9a-fA-F]{4}|.)", re.S)


def _js_unescape(s):
    """解 JS 单引号字符串的转义(\\uXXXX / \\" / \\\\ / \\/ 等),
    已是明文的非 ASCII 字符原样保留(不能用 unicode_escape,会弄坏明文韩文)。"""
    def rep(m):
        esc = m.group(1)
        if esc.startswith("u"):
            return chr(int(esc[1:], 16))
        return {"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f"}.get(esc, esc)
    return _JS_ESC_RE.sub(rep, s)


def _member_of(opt):
    """从选项组合里取成员名:option_name 以 #$% 连接的组名里找 MEMBER 组,
    取 option_value_orginal 同位置的值。没有 MEMBER 组返回 None。"""
    groups = (opt.get("option_name") or "").split("#$%")
    values = opt.get("option_value_orginal") or []
    for i, g in enumerate(groups):
        if "MEMBER" in g.upper():
            if i < len(values):
                return str(values[i]).strip() or None
            return None
    return None


def fetch_product(product_no):
    """抓一个商品页,返回 (title, 选项列表)。
    选项元素:{code, member(or None), stock}。
    只保留 use_stock_original == "T"(启用库存管理)且 stock_number 为数字的组合;
    无 option_stock_data 的商品返回空列表。"""
    html = _get(f"{BASE}/product/detail.html?product_no={product_no}")
    m = re.search(r'<meta property="og:title" content="([^"]*)"', html)
    title = (m.group(1) if m else "").strip()
    m = re.search(r"var option_stock_data = '((?:[^'\\]|\\.)*)'", html)
    if not m:
        return title, []
    try:
        data = json.loads(_js_unescape(m.group(1)))
    except Exception as e:
        print(f"  beatroad {product_no}: option_stock_data 解析失败: {e}")
        return title, []
    options = []
    for code, v in data.items():
        if not isinstance(v, dict):
            continue
        if str(v.get("use_stock_original")) != "T":
            continue    # 不管理库存的组合:库存是虚设值,跳过
        stock = v.get("stock_number")
        if not isinstance(stock, (int, float)):
            continue
        options.append({"code": code, "member": _member_of(v), "stock": int(stock)})
    return title, options


def product_sales(options, state, product_no, fallback_label):
    """把一个商品的选项库存换算成 {label: 估算已售},同时更新 state 的 cap。"""
    if not options:
        return {}
    if len(options) > 1:
        stocks = [o["stock"] for o in options]
        if len(set(stocks)) > 1:
            # 组合库存互不相同 -> 真分池,按组合(成员)拆分
            out = {}
            for o in options:
                key = f"{product_no}:{o['code']}"
                cap = max(state.get(key, 0), o["stock"])
                state[key] = cap
                name = o["member"] or fallback_label or str(product_no)
                out[name] = out.get(name, 0) + max(0, cap - o["stock"])
            return out
        # 全部组合库存完全一致 -> 疑似共享池,整商品回退一行
        cur = stocks[0]
        key = f"{product_no}:shared"
        cap = max(state.get(key, 0), cur)
        state[key] = cap
        return {fallback_label or str(product_no): max(0, cap - cur)}
    o = options[0]
    key = f"{product_no}:{o['code']}"
    cap = max(state.get(key, 0), o["stock"])
    state[key] = cap
    name = o["member"] or fallback_label or str(product_no)
    return {name: max(0, cap - o["stock"])}


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}(抓不到/无库存字段的商品跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_product(p["productNo"])
        except Exception as e:
            print(f"  beatroad {p.get('productNo')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if data is None:
                continue
            _title, options = data
            if not options:
                print(f"  beatroad {p.get('productNo')}: 无可用库存选项,跳过")
                continue
            sold_map = product_sales(options, state, p["productNo"],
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "beatroad",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "beatroad",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("beatroad", {}).get("events", [])


def main():
    events = load_events()
    print(f"[beatroad] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = load_json(STATE, {})
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, state)
               for ev in events]
    json.dump(state, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "beatroad", "name": "Beatroad (beatroad.co.kr)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "beatroad_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("beatroad 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
