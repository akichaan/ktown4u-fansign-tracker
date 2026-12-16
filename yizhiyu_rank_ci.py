#!/usr/bin/env python3
"""
yizhiyu_rank(一直娱 withfans 专题销量順位)抓取器 —— 相対信号型
====================================================================
サイン会商品は sales_secret=1 で販売数がサーバー側マスクされ、
surplus_no も 999 固定のため実数は読めない(2026-12-16実測)。
代わりに专题商品一覧の销量順ソートがログインなしで効く:
  POST https://www.withfans.com/aidouapi/subject/subjectMergeShopList
  data: subjectId, pageNo, pageSize, sort=2(销量順), order_type=2(降順)
順序はサーバー側の真の販売順とみられる(お気に入り数順とは不一致)。
枚数換算は不可。同一专题内の過去回も混ざるため、登録商品の
专题内順位(global rank)をそのまま記録する。

产出 data/track_<事件id>.csv(time, member, sales, delta)
  sales = -rank(順位が上がるほど増える。通知の delta>0 と整合)
  例: sales=-3 は专题内3位。
配置:track_config.json の "yizhiyuRank" 段
  events[].subjectId と products[].productId(=encryptionId)/label。
署名は yizhiyu_ci の公開署名方式を再利用する。
"""
import csv
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone, timedelta

try:
    import pending as _pending
except Exception:
    _pending = None

import yizhiyu_ci as _yz

BJ = timezone(timedelta(hours=8))
DATADIR = "data"
API_URL = "https://www.withfans.com/aidouapi/subject/subjectMergeShopList"
os.makedirs(DATADIR, exist_ok=True)


def load_json(p, d):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def fetch_page(subject_id, page_no, page_size=50):
    """销量順(降順)で1ページ取得し datas(list) を返す。"""
    last_err = None
    for _ in range(3):
        try:
            params = {
                "subjectId": str(subject_id),
                "pageNo": str(page_no),
                "pageSize": str(page_size),
                "sort": "2",
                "order_type": "2",
                "P": "web_pop",
                "V": "4.2.19",
                "sv": "2",
                "clientDevice": _yz.UA,
                "FKEY": str(uuid.uuid4()),
                "signTime": str(int(time.time() * 1000) + 8 * 3600 * 1000),
            }
            kv = sorted(f"{k}={v}" for k, v in params.items())
            params["sign"] = hashlib.md5(
                ("&".join(kv) + _yz.SIGN_SECRET).encode()).hexdigest()
            req = urllib.request.Request(
                API_URL, data=urllib.parse.urlencode(params).encode(),
                headers={"Content-Type": "application/x-www-form-urlencoded",
                         "User-Agent": _yz.UA,
                         "Accept-Encoding": "identity",
                         "Connection": "close"}, method="POST")
            with _yz._OPENER.open(req, timeout=60) as r:
                resp = json.loads(r.read().decode("utf-8"))
            if resp.get("resultCode") != "01":
                raise RuntimeError(
                    f"resultCode={resp.get('resultCode')} msg={resp.get('msg')}")
            return resp.get("datas") or []
        except Exception as e:
            last_err = e
            time.sleep(5)
    raise last_err


def fetch_ranks(ev, max_pages=20):
    """登録商品の专题内順位 {label: rank(1始まり)} を返す。"""
    want = {p["productId"]: (p.get("label") or p["productId"])
            for p in ev.get("products", [])}
    found = {}
    rank = 0
    for page in range(1, max_pages + 1):
        items = fetch_page(ev["subjectId"], page)
        if not items:
            break
        for it in items:
            rank += 1
            eid = it.get("encryptionId")
            if eid in want and want[eid] not in found:
                found[want[eid]] = rank
        if len(found) >= len(want):
            break
    return found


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
    ranks = fetch_ranks(ev)
    rows = []
    for label, rank in ranks.items():
        sold = -rank  # 順位が上がるほど増える形
        last = prev.get(label)
        rows.append({"time": ts, "member": label, "sales": sold,
                     "delta": "" if last is None else sold - last})
    if rows:
        with open(path, "a", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["time", "member", "sales", "delta"])
            for r in rows:
                w.writerow([r["time"], r["member"], r["sales"], r["delta"]])
                if _pending:
                    _pending.add(path, [r["time"], r["member"],
                                        r["sales"], r["delta"]])
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "yizhiyu_rank", "status": "live", "tracked": True,
            "total": sum(r["sales"] for r in rows), "members": len(rows),
            "hasSummary": False}


def ended_entry(ev):
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "yizhiyu_rank", "status": "ended", "tracked": False,
            "total": sum(prev.values()), "members": len(prev),
            "hasSummary": False, "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get(
        "yizhiyuRank", {}).get("events", [])


def main():
    events = load_events()
    print(f"[yizhiyu_rank] 启动 events={len(events)}")
    if not events:
        return
    summary = [ended_entry(ev) if ev.get("ended") else poll_event(ev)
               for ev in events]
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "yizhiyu_rank",
                        "name": "Yizhiyu Rank (一直娱 专题销量順位・相対信号)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "yizhiyu_rank_index.json"),
                        "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("yizhiyu_rank 抓取完成:",
          [(s["title"], s["members"]) for s in summary])


if __name__ == "__main__":
    main()
