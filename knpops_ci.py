#!/usr/bin/env python3
"""
knpops(KnPOPS, knpops.com)抓取器 —— 库存型
====================================================================
商品页(?pn=product.view&pcode=<pcode>)の数量変更時に呼ばれる公開AJAX:
  POST http://www.knpops.com/program/_pro.php
  data: _mode=get_pstock, pcode=<pcode>
応答は在庫数のテキストのみ(ログイン不要、2026-12-14実測)。
httpsは接続が切れることがあるため http を使う(実測でhttpのみ安定)。

成员別はオプションではなく商品別(pcode別)に分かれる。
估算已售 = cap − 当前库存,cap = 追踪以来见过的最大库存
(state 文件 data/knpops_state.json 保存)。
追踪中途开始的活动估算会系统性偏低;商家补货会抬高 cap。

产出 data/track_<事件id>.csv(time, member, sales, delta)+ data/knpops_index.json。
配置:track_config.json の "knpops" 段(手动登记 pcode と label)。
代理:KNOPS_PROXY(默认直连)。
"""
import contextlib
import csv
import json
import os
import queue
import threading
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
STATE = os.path.join(DATADIR, "knpops_state.json")
BASE = "http://www.knpops.com"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0",
    "Accept": "text/plain,*/*",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
    "Referer": BASE + "/",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
os.makedirs(DATADIR, exist_ok=True)

_PROXY = (os.environ.get("KNOPS_PROXY") or "").strip()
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


def fetch_stock(pcode):
    """get_pstock を叩いて在庫数(int)を返す。数字でなければ例外。"""
    data = urllib.parse.urlencode(
        {"_mode": "get_pstock", "pcode": pcode}).encode()
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(
                BASE + "/program/_pro.php", data=data, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                body = r.read().decode("utf-8", "ignore").strip()
            return int(float(body))
        except Exception as e:
            last_err = e
            time.sleep(3)
    raise last_err


def fetch_agg(ev, state):
    """契约函数:返回 {label: 估算已售(库存推定)}。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_stock(p["pcode"])
        except Exception as e:
            print(f"  knpops {p.get('pcode')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, stock in ex.map(_fetch, products):
            if stock is None:
                continue
            key = p["pcode"]
            cap = max(state.get(key, 0), stock)
            state[key] = cap
            label = p.get("label") or key
            out[label] = out.get(label, 0) + max(0, cap - stock)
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


def fetch_event(ev, state):
    """取得だけ(ネットワーク)。ロック外で呼ぶ。行は pending 台帳へ先行記帳するので、
    書き込みが commit 待ちで遅れても、プロセスが死んでも行は失われない
    (delta は書き込み/合流時に pending.normalize が再計算する)。"""
    eid = ev["id"]
    path = os.path.join(DATADIR, f"track_{eid}.csv")
    ts = datetime.now(BJ).isoformat(timespec="seconds")
    agg = fetch_agg(ev, state)
    if _pending:
        for member, sold in agg.items():
            _pending.add(path, [ts, member, sold, ""])
    return {"ev": ev, "ts": ts, "agg": agg}


def write_event(snap):
    """書き込みだけ。呼び出し側が _io_guard() の中で呼ぶこと。
    pending.normalize は (time,member) で重複排除し delta を再計算するので、
    commit 側 reconcile が先に行を入れていても二重にならない。"""
    ev, ts, agg = snap["ev"], snap["ts"], snap["agg"]
    eid = ev["id"]
    path = os.path.join(DATADIR, f"track_{eid}.csv")
    rows = [[ts, member, sold, ""] for member, sold in agg.items()]
    total = sum(agg.values())
    if rows:
        if _pending:
            _pending.normalize(path, rows)
        else:
            prev = last_sales(path)
            new = not os.path.exists(path) or os.path.getsize(path) == 0
            with open(path, "a", newline="", encoding="utf-8-sig") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(["time", "member", "sales", "delta"])
                for r in rows:
                    last = prev.get(r[1])
                    w.writerow([r[0], r[1], r[2],
                                "" if last is None else r[2] - last])
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "knpops",
            "status": "live", "tracked": True, "total": total,
            "members": len(rows), "hasSummary": False}


def poll_event(ev, state):
    """互換用: 取得+書き込みを続けて行う(単体実行・旧呼び出し用)。"""
    return write_event(fetch_event(ev, state))


def ended_entry(ev):
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid), "platform": "knpops",
            "status": "ended", "tracked": False, "total": sum(prev.values()),
            "members": len(prev), "hasSummary": False,
            "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("knpops", {}).get("events", [])


_STATE_CACHE = None
_WRITE_Q = queue.Queue(maxsize=240)   # 60秒間隔で約4時間分。満杯時のみ取得側が待つ
_WRITER_LOCK = threading.Lock()
_WRITER_STARTED = False


def _get_state():
    """state(cap)はプロセス内キャッシュを正とする。書き込みが遅れている間に
    次の取得が古い state ファイルを読み直して cap が後退するのを防ぐ。"""
    global _STATE_CACHE
    if _STATE_CACHE is None:
        _STATE_CACHE = load_json(STATE, {})
    return _STATE_CACHE


def _write_cycle(snaps, state_snap):
    summary = [ended_entry(s["ev"]) if s.get("ended") else write_event(s)
               for s in snaps]
    json.dump(state_snap, open(STATE, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "knpops", "name": "KnPOPS (knpops.com)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "knpops_index.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print("knpops 書き込み完了:",
          [(x["title"], "total=" + str(x["total"]), x["members"]) for x in summary],
          "queue=", _WRITE_Q.qsize())


def _writer(guard):
    while True:
        snaps, state_snap = _WRITE_Q.get()
        try:
            with guard():
                _write_cycle(snaps, state_snap)
        except Exception as e:
            print("knpops 書き込み出错:", e)
        finally:
            _WRITE_Q.task_done()


def _ensure_writer(guard):
    global _WRITER_STARTED
    with _WRITER_LOCK:
        if not _WRITER_STARTED:
            threading.Thread(target=_writer, args=(guard,),
                             daemon=True).start()
            _WRITER_STARTED = True


def main(guard=None):
    """guard が渡されたら取得はロック外、書き込みはキュー経由で guard 内。
    commit/push が何分かかっても取得の60秒刻みは止まらない。
    guard なし(単体実行)は従来どおり同期で取得+書き込み。"""
    events = load_events()
    print(f"[knpops] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return
    state = _get_state()
    snaps = [{"ev": ev, "ended": True} if ev.get("ended")
             else fetch_event(ev, state) for ev in events]
    if guard is None:
        _write_cycle(snaps, dict(state))
    else:
        _ensure_writer(guard)
        if _WRITE_Q.qsize():
            print(f"knpops 書き込み待ち {_WRITE_Q.qsize()} 件(commit待ちでも取得は継続)")
        _WRITE_Q.put((snaps, dict(state)))


if __name__ == "__main__":
    main()
