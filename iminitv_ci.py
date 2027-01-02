#!/usr/bin/env python3
"""
iminitv(爱迷你、imini.tv)抓取器 —— 库存型
====================================================================
商品ページは JS チャレンジで遮断されるが、ページ内 JS が使う公開
API はログイン不要で応答する(2027-01-02 実測、ALLDAY PROJECT 3.0回):
  POST https://www.imini.tv/mallorder/api/specinfo.php
       (form: pro_id=<商品ID>, username=<店舗slug>)
応答 JSON:
  "pro_stock": "<商品全体の残在庫>"        (文字列)
  "pro_spec":  {"<paramId>": {"name": "<メンバー名>",
                              "pro_stock": "<規格別残在庫>", ...}, ...}
               (規格なし商品では空配列 [])
メンバー別規格がある商品では、商品レベル pro_stock はデフォルト
規格の値と一致するだけなので使わず、pro_spec の規格別 pro_stock
だけを数える(2.0回実測: 各メンバー在庫が互いに異なる独立プール。
初期値 10000 からメンバーごとに減っていた)。

本模块只用库存推定销量(同 my1pick / novera の库存型契约):
  估算已售 = cap − 当前库存
  cap = data/iminitv_state.json に保存する「見た最大の在庫」で、
  初回取得値がそのまま初期 cap になる。iminitv の签售商品は初期
  在庫が読めないため、販売開始前から追跡を始めた回でない限り、
  sales は「記録開始時点からの増分」であり絶対数ではない。
  商品設定に initialStock があれば初回だけ cap の初期値として使う
  (販売開始直後に登録できた回用、my1pick の 999 と同じ扱い)。
  注文取消等で在庫が戻れば sales も減る(実績ベース)。

产出 data/track_<事件id>.csv(time, member, sales, delta)
     + data/iminitv_index.json。
member 列は "<商品label> <メンバー名>"(規格なし商品は label のみ)。
配置:track_config.json の "iminitv" 段
      (products: proId / username / label / initialStock任意)。
时间:リポジトリ統一の BJ(UTC+8)で記録する(締切も CST=BJ で書く)。
活动終了:config の ended=true、または end + 2日 を過ぎたら ended
      扱いにして記録を止める(締切後約2日の反映バッファ、慣例どおり)。
代理:IMINITV_PROXY(默认直连)。
"""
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
STATE = os.path.join(DATADIR, "iminitv_state.json")
API = "https://www.imini.tv/mallorder/api/specinfo.php"
HDRS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
                  "AppleWebKit/605.1.15 (KHTML, like Gecko) "
                  "Version/17.0 Mobile/15E148 Safari/604.1",
    "Accept": "application/json,*/*",
    "Accept-Language": "zh-CN,zh;q=0.9,ko;q=0.8",
    "Content-Type": "application/x-www-form-urlencoded",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
os.makedirs(DATADIR, exist_ok=True)

_PROXY = (os.environ.get("IMINITV_PROXY") or "").strip()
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


def fetch_specinfo(pro_id, username):
    """specinfo API を叩いて JSON を返す。code != 200 は例外。"""
    body = urllib.parse.urlencode(
        {"pro_id": pro_id, "username": username}).encode()
    last_err = None
    for _ in range(3):
        try:
            req = urllib.request.Request(API, data=body, headers=HDRS)
            with _OPENER.open(req, timeout=30) as r:
                data = json.loads(r.read().decode("utf-8", "ignore"))
            if str(data.get("code")) != "200":
                raise RuntimeError(f"specinfo code={data.get('code')} "
                                   f"err={data.get('err_msg')}")
            return data
        except Exception as e:
            last_err = e
            time.sleep(3)
    raise last_err


def parse_stocks(data):
    """応答 JSON -> [(state_key用の規格ID or None, 表示名 or None, stock)]。
    規格がある商品は規格別のみ(商品レベルはデフォルト規格の値なので
    二重に数えない)。規格が無ければ商品レベル1件。"""
    spec = data.get("pro_spec")
    if isinstance(spec, dict) and spec:
        out = []
        for sid, s in spec.items():
            try:
                out.append((str(sid), (s.get("name") or "").strip(),
                            int(s.get("pro_stock"))))
            except (TypeError, ValueError):
                continue
        if out:
            return out
    try:
        return [(None, None, int(data.get("pro_stock")))]
    except (TypeError, ValueError):
        return []


def _cap(state, key, stock, initial):
    """cap(見た最大在庫)を更新して返す。state 未登録なら初回取得値
    (または設定 initialStock)を cap の初期値にする。"""
    if key not in state:
        state[key] = int(initial) if initial is not None else int(stock)
    if stock > state[key]:
        state[key] = int(stock)
    return state[key]


def fetch_agg(ev, state):
    """契约函数:返回 {"<label> <成员>": 估算已售(記録開始からの増分)}。
    cap の更新は state へ書き込むだけで、保存は書き込み側が行う。"""
    products = ev.get("products", [])

    def _fetch(p):
        try:
            return p, fetch_specinfo(p["proId"], p.get("username", ""))
        except Exception as e:
            print(f"  iminitv {p.get('proId')} 抓取失败: {e}")
            return p, None

    out = {}
    with ThreadPoolExecutor(max_workers=min(8, len(products) or 1)) as ex:
        for p, data in ex.map(_fetch, products):
            if not data:
                continue
            stocks = parse_stocks(data)
            if not stocks:
                print(f"  iminitv {p.get('proId')} 在庫未検出"
                      "(ページ構造変更?)")
                continue
            label = p.get("label") or f"product{p['proId']}"
            initial = p.get("initialStock")
            for sid, name, stock in stocks:
                key = f"{p['proId']}:{sid or '*'}"
                cap = _cap(state, key, stock, initial)
                member = f"{label} {name}" if name else label
                out[member] = out.get(member, 0) + max(0, cap - int(stock))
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
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "iminitv", "status": "live", "tracked": True,
            "total": total, "members": len(rows), "hasSummary": False}


def poll_event(ev, state):
    """互換用: 取得+書き込みを続けて行う(単体実行・旧呼び出し用)。"""
    return write_event(fetch_event(ev, state))


def ended_entry(ev):
    eid = ev["id"]
    prev = last_sales(os.path.join(DATADIR, f"track_{eid}.csv"))
    return {"eventNo": eid, "title": ev.get("name", eid),
            "platform": "iminitv", "status": "ended", "tracked": False,
            "total": sum(prev.values()), "members": len(prev),
            "hasSummary": False, "end": ev.get("end", "")}


def is_ended(ev, now=None):
    """config の ended=true、または締切(end)+2日を過ぎたら終了扱い
    (締切後約2日まで記録する慣例。end は BJ 表記)。"""
    if ev.get("ended"):
        return True
    end = ev.get("end")
    if not end:
        return False
    try:
        deadline = datetime.strptime(end, "%Y-%m-%d %H:%M")
    except ValueError:
        return False
    now = now or datetime.now(BJ).replace(tzinfo=None)
    return now > deadline + timedelta(days=2)


def load_events():
    return load_json("track_config.json", {}).get("iminitv", {}).get("events", [])


_WRITE_Q = queue.Queue(maxsize=240)   # 60秒間隔で約4時間分。満杯時のみ取得側が待つ
_WRITER_LOCK = threading.Lock()
_WRITER_STARTED = False


def _write_cycle(snaps, state):
    summary = [ended_entry(s["ev"]) if s.get("ended") else write_event(s)
               for s in snaps]
    json.dump(state, open(STATE, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    idx = {"updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "platform": {"id": "iminitv",
                        "name": "iminitv (imini.tv)",
                        "supported": True, "events": summary}}
    json.dump(idx, open(os.path.join(DATADIR, "iminitv_index.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print("iminitv 書き込み完了:",
          [(x["title"], "total=" + str(x["total"]), x["members"]) for x in summary],
          "queue=", _WRITE_Q.qsize())


def _writer(guard):
    while True:
        snaps, state = _WRITE_Q.get()
        try:
            with guard():
                _write_cycle(snaps, state)
        except Exception as e:
            print("iminitv 書き込み出错:", e)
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
    print(f"[iminitv] 启动 events={len(events)} 代理={'已启用' if _PROXY else '直连'}")
    if not events:
        return False
    state = load_json(STATE, {})
    snaps = [{"ev": ev, "ended": True} if is_ended(ev)
             else fetch_event(ev, state) for ev in events]
    # 1件でも商品が取れたら True。全滅なら False を返す。
    ok = any(s.get("agg") for s in snaps if not s.get("ended"))
    if guard is None:
        _write_cycle(snaps, state)
    else:
        _ensure_writer(guard)
        if _WRITE_Q.qsize():
            print(f"iminitv 書き込み待ち {_WRITE_Q.qsize()} 件(commit待ちでも取得は継続)")
        _WRITE_Q.put((snaps, state))
    return ok


if __name__ == "__main__":
    main()
