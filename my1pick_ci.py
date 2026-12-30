#!/usr/bin/env python3
"""
my1pick Shop(shop.my1pick.com、運営:株式会社ドゥハブ)抓取器 —— 库存型
====================================================================
商品ページ(ログイン不要、2026-12-30実測):
  GET https://shop.my1pick.com/shop/product/<productId>
ページは Next.js 製で、HTML内の埋め込みデータ(RSCペイロード)に
商品JSONがエスケープされた形で入っている:
  "optionValue1":"<メンバー名>", "stock":N   (オプション=メンバー別)
  "saleEndAt":"...", "stock":N               (商品レベルの合計在庫)
イベント商品では全オプションの初期在庫が 999 で、売れた分だけ
実際に減る(実測: YUHZ 544 の一部メンバーだけ減少し、商品合計も連動)。
  估算已售(メンバー別) = max(0, initialStock - stock)
メンバー名は "준성 JUNSEONG" 形式(韓国語+ローマ字)。
オプションが2軸ある商品には未対応(optionValue1 のみ読む)。

注意: 在庫が販売連動である確認は現時点で YUHZ 回の1商品のみ。
999 がダミー上限で減らない回があり得るため、動かない場合は
判別材料として記録する。

产出 data/track_<事件id>.csv(time, member, sales, delta)
     + data/my1pick_index.json。
member 列は "<商品label> <メンバー名>"(商品とメンバーを区別するため)。
配置:track_config.json の "my1pick" 段
      (products: productId / label / initialStock)。
时间:リポジトリ統一の BJ(UTC+8)で記録する(他モジュール・
      telegram_notify の前提に合わせる。締切等の現地表示は KST)。
代理:MY1PICK_PROXY(默认直连)。
"""
import csv
import json
import os
import queue
import re
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

try:
    import pending as _pending
except Exception:
    _pending = None

BJ = timezone(timedelta(hours=8))
DATADIR = "data"
BASE = "https://shop.my1pick.com"
HDRS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0",
    "Accept": "text/html,*/*",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
    "Referer": BASE + "/",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
os.makedirs(DATADIR, exist_ok=True)

_PROXY = (os.environ.get("MY1PICK_PROXY") or "").strip()
if _PROXY:
    _OPENER = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": _PROXY, "https": _PROXY}))
else:
    _OPENER = urllib.request.build_opener()

_OPT_RE = re.compile(r'"optionValue1":"([^"]+)","stock":(\d+)')
_TOTAL_RE = re.compile(r'"saleEndAt":"[^"]+","stock":(\d+)')


def load_json(p, d):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def fetch_page(product_id):
    url = f"{BASE}/shop/product/{product_id}"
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


def parse_product(html):
    """埋め込みJSONは \\" エスケープされているので戻してから読む。
    返回 ({成员名: stock}, 商品合計stock or None)。"""
    txt = html.replace('\\"', '"')
    options = {}
    for name, stock in _OPT_RE.findall(txt):
        name = name.strip()
        if name and name not in options:
            options[name] = int(stock)
    m = _TOTAL_RE.search(txt)
    total = int(m.group(1)) if m else None
    return options, total


def fetch_agg(ev):
    """契约函数:返回 {"<label> <成员>": 估算已售}。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, parse_product(fetch_page(p["productId"]))
        except Exception as e:
            print(f"  my1pick {p.get('productId')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if not data:
                continue
            options, total = data
            if not options:
                print(f"  my1pick {p.get('productId')} オプション未検出(ページ構造変更?)")
                continue
            if total is not None and sum(options.values()) != total:
                print(f"  my1pick {p.get('productId')} 在庫合計不一致 "
                      f"(options={sum(options.values())} total={total})、"
                      "メンバー別値を採用")
            label = p.get("label") or f"product{p['productId']}"
            initial = p.get("initialStock", 999)
            for member, stock in options.items():
                key = f"{label} {member}"
                out[key] = out.get(key, 0) + max(0, int(initial) - int(stock))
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


def fetch_event(ev):
    """取得だけ(ネットワーク)。ロック外で呼ぶ。行は pending 台帳へ先行記帳するので、
    書き込みが commit 待ちで遅れても、プロセスが死んでも行は失われない
    (delta は書き込み/合流時に pending.normalize が再計算する)。"""
    eid = ev["id"]
    path = os.path.join(DATADIR, f"track_{eid}.csv")
    ts = datetime.now(BJ).isoformat(timespec="seconds")
    agg = fetch_agg(ev)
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
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "my1pick", "status": "live", "tracked": True,
            "total": total, "members": len(rows), "hasSummary": False}


def poll_event(ev):
    """互換用: 取得+書き込みを続けて行う(単体実行・旧呼び出し用)。"""
    return write_event(fetch_event(ev))


def ended_entry(ev):
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "my1pick", "status": "ended", "tracked": False,
            "total": sum(prev.values()), "members": len(prev),
            "hasSummary": False, "end": ev.get("end", "")}


def load_events():
    return load_json("track_config.json", {}).get("my1pick", {}).get("events", [])


_WRITE_Q = queue.Queue(maxsize=240)   # 60秒間隔で約4時間分。満杯時のみ取得側が待つ
_WRITER_LOCK = threading.Lock()
_WRITER_STARTED = False


def _write_cycle(snaps):
    summary = [ended_entry(s["ev"]) if s.get("ended") else write_event(s)
               for s in snaps]
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "my1pick",
                        "name": "my1pick Shop (shop.my1pick.com)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "my1pick_index.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print("my1pick 書き込み完了:",
          [(x["title"], "total=" + str(x["total"]), x["members"]) for x in summary],
          "queue=", _WRITE_Q.qsize())


def _writer(guard):
    while True:
        snaps = _WRITE_Q.get()
        try:
            with guard():
                _write_cycle(snaps)
        except Exception as e:
            print("my1pick 書き込み出错:", e)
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
    print(f"[my1pick] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return False
    snaps = [{"ev": ev, "ended": True} if ev.get("ended")
             else fetch_event(ev) for ev in events]
    # 1件でも商品ページが取れたら True。全滅なら False を返す。
    ok = any(s.get("agg") for s in snaps if not s.get("ended"))
    if guard is None:
        _write_cycle(snaps)
    else:
        _ensure_writer(guard)
        if _WRITE_Q.qsize():
            print(f"my1pick 書き込み待ち {_WRITE_Q.qsize()} 件(commit待ちでも取得は継続)")
        _WRITE_Q.put(snaps)
    return ok


if __name__ == "__main__":
    main()
