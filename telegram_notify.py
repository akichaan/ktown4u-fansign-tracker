#!/usr/bin/env python3
"""Telegram通知(本格版): data/track_*.csv の動き(delta!=0)をTelegramへ送る。

- 前回どこまで通知したかを telegram_state.json (リポジトリ直下。
  data/ の中だとトラッカー側のコミットで消されるため外に置く) に記録し、
  (前回時刻, 今回時刻] の動きだけを送る。重複なし・取りこぼしなし。
- GitHubの定期実行が遅れたり飛んだりしても、次回実行でまとめて拾う。
- 遡り上限は24時間(初回や長期停止時に古い動きを大量送信しないため)。
- 環境変数 TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID が未設定なら何もせず、状態も進めない。
- 送信に失敗したら状態を進めない(次回再送)。
- 状態ファイルのコミットはワークフロー側(telegram-notify.yml)が行う。
- 二重送信対策(2026-12-26追加): 通知の実行が2つ重なると、両方が古い状態を
  読んで同じ内容を送ってしまう。起動時と送信直前に origin/main の最新の
  状態を取り直し、別の実行が先に通知済みの分は送らないようにする。
"""

import csv
import glob
import json
import os
import subprocess
import sys
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone


STATE_PATH = "telegram_state.json"
MAX_LOOKBACK = timedelta(hours=24)
JST = timezone(timedelta(hours=9))


SHOP_LABELS = [
    ("track_starriver_", "StarRiver"),
    ("track_yizhiyu_", "一直娱"),
    ("track_applemusic_", "Apple Music"),
    ("track_musicplant_", "MusicPlant"),
    ("track_beatroad_", "Beatroad"),
    ("track_musicart_", "MusicArt"),
    ("track_novera_", "NOVERA"),
    ("track_weidian_", "weidian"),
    ("track_kpopnara_", "KPOP NARA"),
    ("track_fanme_", "Fanme"),
    ("track_musicndrama_", "MusicNDrama"),
    ("track_kmonstar_tw_", "kmonstar台湾"),
    ("track_my1pick_", "my1pick"),
    ("track_iminitv_", "iminitv"),
]


def label_for(path):
    name = os.path.basename(path)
    for prefix, shop in SHOP_LABELS:
        if name.startswith(prefix):
            rest = name[len(prefix):-4].replace("_", " ")
            return f"{shop} {rest}".strip()
    if name.startswith("track_") and name[6:-4].isdigit():
        return f"Ktown4u {name[6:-4]}"
    return name[:-4].replace("_", " ")


def _parse_state_text(text):
    t = datetime.fromisoformat(json.loads(text)["notified_until"])
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return t


def load_state(now):
    """前回通知済み時刻を返す。無ければ直近35分だけ(初回)。"""
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            t = _parse_state_text(f.read())
        return max(t, now - MAX_LOOKBACK)
    except Exception:
        return now - timedelta(minutes=35)


def remote_state(now):
    """origin/main にコミット済みの notified_until を返す。取れなければ None。

    実行開始時点のチェックアウトは古いことがあるため、送信前に最新の
    状態を取り直して二重送信を防ぐ。
    """
    try:
        subprocess.run(
            ["git", "fetch", "--depth=1", "origin", "main"],
            check=True, timeout=60, capture_output=True,
        )
        out = subprocess.run(
            ["git", "show", "FETCH_HEAD:" + STATE_PATH],
            check=True, timeout=30, capture_output=True,
        )
        t = _parse_state_text(out.stdout.decode("utf-8"))
        return max(t, now - MAX_LOOKBACK)
    except Exception:
        return None


def save_state(now):
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump({"notified_until": now.isoformat()}, f)


def collect_lines(since, now):
    lines = []
    for path in sorted(glob.glob("data/track_*.csv")):
        per_member = defaultdict(lambda: [0, None])  # member -> [delta_sum, latest_sales]
        try:
            with open(path, encoding="utf-8-sig", newline="") as f:
                for row in csv.DictReader(f):
                    try:
                        t = datetime.fromisoformat(row["time"])
                        delta = float(row["delta"])
                        sales = float(row["sales"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    if t.tzinfo is None:
                        t = t.replace(tzinfo=timezone(timedelta(hours=8)))
                    if t <= since or t > now or delta == 0:
                        continue
                    member = (row.get("member") or "").strip() or "-"
                    per_member[member][0] += delta
                    per_member[member][1] = sales
        except OSError:
            continue
        for member, (dsum, latest) in sorted(per_member.items()):
            if dsum == 0:
                continue
            sign = "+" if dsum > 0 else ""
            lines.append(
                f"・{label_for(path)} / {member}: {sign}{dsum:g}（累計 {latest:g}）"
            )
    return lines


def main():
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("TELEGRAM secrets not set; skip")
        return 0

    now = datetime.now(timezone.utc)
    since = load_state(now)

    # 二重送信対策1: 起動時点でコミット済みの最新状態に合わせる
    r = remote_state(now)
    if r is not None and r > since:
        since = r

    lines = collect_lines(since, now)

    if lines:
        # 二重送信対策2: 送信直前にもう一度取り直し、先行した実行と
        # 重なっていたら、その実行が通知済みの分を除いて組み直す
        r2 = remote_state(now)
        if r2 is not None and r2 > since:
            since = r2
            lines = collect_lines(since, now)

    if not lines:
        print("no movement; silent")
        save_state(now)
        return 0

    stamp = now.astimezone(JST).strftime("%m/%d %H:%M")
    since_stamp = since.astimezone(JST).strftime("%m/%d %H:%M")
    content = f"📈 動きあり（{since_stamp}〜{stamp} JST）\n" + "\n".join(lines)
    if len(content) > 3900:
        content = content[:3900] + "\n…（以下省略）"

    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps({"chat_id": chat_id, "text": content}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            print(f"sent: HTTP {resp.status}")
    except Exception as e:  # 送信失敗時は状態を進めず次回再送
        print(f"send failed: {e}")
        return 0

    save_state(now)
    return 0


if __name__ == "__main__":
    sys.exit(main())
