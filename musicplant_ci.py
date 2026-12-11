#!/usr/bin/env python3
"""
musicplant(グローバル musicplant.co)抓取器
====================================================================
musicplant 有两个店面:韩文站 www(Makeshop,branduid)和全球站 en(pid 制)。
全球站商品页无需登录,页内嵌 makeshop.init 的 xid_info JSON,其中:
  sell_count          累计销量(店铺侧计数,可能含展示修正)
  makeshop_sell_count 累计销量(Makeshop 核心计数)
默认取 sell_count(track_config.json 的 musicplant.countField 可切换)。
每个成员是独立商品(独立 pid)→ 真正的分成员销量,和 fanme 同理。

接口(均无需认证):
  商品页 GET https://musicplant.co/Product/Detail/view/pid/{pid}
  列表页 GET https://musicplant.co/Product/Category/list/cid/{cid}/page/{n}/pnum/30
  搜索页 GET https://musicplant.co/Search/Product/result/keyword/{kw}

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/musicplant_index.json。
配置:track_config.json 的 "musicplant" 段(手动登记 pid 为主;autoDiscover=true 时
自动扫描分类页发现签售商品,但成员商品可能不全,重要活动建议手动登记)。
代理:MUSICPLANT_PROXY(默认直连;云端 IP 被封时再启用)。
"""
import csv
import hashlib
import json
import os
import re
import ssl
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
BASE = "https://musicplant.co"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/json,*/*",
    "Accept-Language": "en,ko;q=0.9",
    "Referer": BASE + "/",
}
os.makedirs(DATADIR, exist_ok=True)
_CTX = ssl.create_default_context()
try:
    import certifi
    _CTX = ssl.create_default_context(cafile=certifi.where())
except Exception:
    pass

_PROXY = (os.environ.get("MUSICPLANT_PROXY") or "").strip()
if _PROXY:
    _OPENER = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": _PROXY, "https": _PROXY}),
        urllib.request.HTTPSHandler(context=_CTX))
else:
    _OPENER = urllib.request.build_opener(urllib.request.HTTPSHandler(context=_CTX))

FANSIGN_KW = ("팬사인회", "영상통화", "포토 이벤트", "fansign", "video call", "photo event")
NON_MEMBER_TAGS = ("럭키드로우", "애플특전", "세트", "앨범2종", "앨범3종")


def load_json(p, d):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def _get(url):
    # musicplant 商品页较大(~780KB)且连接偶有中断:重试3次,IncompleteRead 时用已读部分
    import http.client
    last = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                return r.read().decode("utf-8", "ignore")
        except http.client.IncompleteRead as e:
            if e.partial:
                return e.partial.decode("utf-8", "ignore")
            last = e
        except Exception as e:
            last = e
    raise last


def _extract_obj(s, start):
    """从 start(指向 '{')起做括号配平,截取完整 JS 对象文本。"""
    depth, instr, esc = 0, False, False
    for k in range(start, len(s)):
        c = s[k]
        if instr:
            if esc:
                esc = False
            elif c == "\\":
                esc = True
            elif c == '"':
                instr = False
        else:
            if c == '"':
                instr = True
            elif c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
                if depth == 0:
                    return s[start:k + 1]
    return None


def fetch_product(pid, count_field="sell_count"):
    """抓一个商品页,返回 (title, 累计销量)。商品已下架/结束时返回 (title, None)。"""
    html = _get(f"{BASE}/Product/Detail/view/pid/{pid}")
    m = re.search(r'property="og:title" content="([^"]*)"', html)
    title = m.group(1) if m else ""
    if "Detailed information could not be retrieved" in html:
        return title, None     # 已结束/下架商品只回一个 alert 页
    i = html.find("xid_info:")
    if i < 0:
        return title, None
    raw = _extract_obj(html, html.find("{", i))
    if not raw:
        return title, None
    try:
        info = json.loads(raw)
    except Exception:
        return title, None
    v = info.get(count_field)
    if not isinstance(v, (int, float)):
        # 主字段缺失时退回另一个计数
        alt = "makeshop_sell_count" if count_field == "sell_count" else "sell_count"
        v = info.get(alt)
    if not isinstance(v, (int, float)):
        return title, None
    return title, int(v)


def fetch_agg(ev, count_field="sell_count"):
    """契约函数:返回 {成员label: 累计销量}(抓不到的成员跳过)。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_product(p["pid"], count_field)[1]
        except Exception as e:
            print(f"  musicplant {p.get('label')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(12, len(products) or 1)) as ex:
        for p, sold in ex.map(_fetch, products):
            if sold is not None:
                out[p.get("label") or str(p["pid"])] = sold
    return out


# ---------- 自动发现(分类页扫描;成员可能不全,仅作辅助) ----------
def _parse_tags(title):
    """拆标题开头的 [..][..] 标签,返回 (tags, 去掉标签的正文)。"""
    tags, rest = [], title.strip()
    while rest.startswith("["):
        j = rest.find("]")
        if j < 0:
            break
        tags.append(rest[1:j].strip())
        rest = rest[j + 1:].strip()
    return tags, rest


def _classify(title):
    """返回 (日期, 类型key, 成员label或None)。非签售返回 None。"""
    low = title.lower()
    if not any(k in low for k in FANSIGN_KW):
        return None
    tags, _base = _parse_tags(title)
    date, etype = "", ""
    for t in tags:
        m = re.search(r"(\d{1,2})/(\d{1,2})", t)
        if m and not date:
            date = f"{m.group(1)}/{m.group(2)}"
        if "팬사인회" in t or "fansign" in t.lower():
            etype = "fansign"
        elif "영상통화" in t or "video call" in t.lower():
            etype = "videocall"
        elif "포토" in t or "photo" in t.lower():
            etype = "photo"
    if not etype:
        if "영상통화" in title:
            etype = "videocall"
        elif "포토" in title:
            etype = "photo"
        else:
            etype = "fansign"
    member = None
    if tags:
        first = tags[0]
        # 第一个标签不是日期/活动标签、也不是促销标签 -> 视为成员(或单元)名
        if not re.search(r"\d{1,2}/\d{1,2}", first) and \
           not any(k in first for k in ("팬사인회", "영상통화", "포토")) and \
           not any(first.startswith(k) for k in NON_MEMBER_TAGS):
            member = first
    return date, etype, member


def discover(categories=(101, 1519), max_pages=3):
    """契约函数:扫描分类列表页,返回 config 格式的活动列表(按 事件 分组)。"""
    found = {}   # pid -> title
    for cid in categories:
        for page in range(1, max_pages + 1):
            try:
                html = _get(f"{BASE}/Product/Category/list/cid/{cid}/page/{page}/pnum/30")
            except Exception as e:
                print(f"musicplant discover cid={cid} page={page} 失败: {e}")
                break
            new = 0
            for m in re.finditer(r'href="[^"]*/Product/Detail/view/pid/(\d+)[^"]*"[^>]*>(.*?)</a>',
                                 html, re.S):
                t = re.sub(r"<[^>]+>", "", m.group(2)).strip()
                t = re.sub(r"\s+", " ", t)
                # 列表页标题后常跟价格文本,截到价格为止
                t = re.split(r"\s\d[\d,]*\.?\d*\s*USD", t)[0].strip()
                if t and m.group(1) not in found:
                    found[m.group(1)] = t
                    new += 1
            if new == 0:
                break
    groups = {}
    for pid, title in found.items():
        c = _classify(title)
        if not c:
            continue
        date, etype, member = c
        _tags, base = _parse_tags(title)
        key = (date, etype, base)
        g = groups.setdefault(key, {"date": date, "etype": etype, "base": base, "products": []})
        label = (member + " " + {"fansign": "팬사인", "videocall": "영상통화", "photo": "포토"}[etype]) \
            if member else {"fansign": "단체 팬사인", "videocall": "단체 영상통화", "photo": "단체 포토"}[etype]
        g["products"].append({"pid": int(pid), "label": label})
    events = []
    for g in groups.values():
        g["products"].sort(key=lambda p: p["pid"])
        h = hashlib.sha1((g["date"] + g["etype"] + g["base"]).encode("utf-8")).hexdigest()[:6]
        mmdd = g["date"].replace("/", "")
        events.append({
            "id": f"musicplant_{mmdd}_{g['etype']}_{h}",
            "name": (f"[{g['date']} {g['etype']}] " + g["base"])[:80],
            "products": g["products"],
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


def poll_event(ev, count_field="sell_count"):
    eid = ev["id"]
    path = os.path.join(DATADIR, f"track_{eid}.csv")
    prev = last_sales(path)
    ts = datetime.now(BJ).isoformat(timespec="seconds")
    new = not os.path.exists(path) or os.path.getsize(path) == 0
    agg = fetch_agg(ev, count_field)
    rows, total = [], 0
    for p in ev.get("products", []):
        member = p.get("label") or str(p["pid"])
        if member not in agg:
            continue
        sold = agg[member]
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
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "musicplant",
            "status": "live", "tracked": True, "total": total, "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    """已结束活动:不再发请求,直接用 CSV 里最后的销量构建索引条目(保留展示)。"""
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "musicplant",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    cfg = load_json("track_config.json", {}).get("musicplant", {})
    events = list(cfg.get("events", []))
    if cfg.get("autoDiscover"):
        try:
            seen = {e["id"] for e in events}
            for ev in discover(cfg.get("discoverCategories", [101, 1519]),
                               int(cfg.get("discoverPages", 3))):
                if ev["id"] not in seen:
                    events.append(ev)
        except Exception as e:
            print("musicplant discover 出错:", e)
    return events, cfg.get("countField", "sell_count")


def main():
    events, count_field = load_events()
    print(f"[musicplant] 启动 events={len(events)} countField={count_field} "
          f"代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev, count_field)
               for ev in events]
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "musicplant", "name": "MusicPlant (musicplant.co)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "musicplant_index.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("musicplant 抓取完成:", [(s["title"], "total=" + str(s["total"]), s["members"]) for s in summary])


if __name__ == "__main__":
    main()
