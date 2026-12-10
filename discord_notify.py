#!/usr/bin/env python3
"""Discord通知: data/track_*.csv の直近の動き(delta!=0)をまとめてWebhookへ送る。

- 環境変数 DISCORD_WEBHOOK_URL が未設定なら何もせず正常終了する。
- 動きがなければ何も送らない(無音)。
- 既定の遡り窓は35分(30分ごとの定期実行を想定)。引数で分を指定可能。
"""
import csv
import glob
import json
import os
import sys
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone

WINDOW_MIN = int(sys.argv[1]) if len(sys.argv) > 1 else 35
JST = timezone(timedelta(hours=9))

SHOP_LABELS = [
    ("track_starriver_", "StarRiver"),
    ("track_yizhiyu_", "一直娱"),
    ("track_applemusic_", "Apple Music"),
    ("track_beatroad_", "Beatroad"),
    ("track_musicart_", "MusicArt"),
    ("track_novera_", "NOVERA"),
    ("track_weidian_", "weidian"),
    ("track_kpopnara_", "KPOP NARA"),
    ("track_fanme_", "Fanme"),
    ("track_musicndrama_", "MusicNDrama"),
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


def main():
    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    if not webhook:
        print("DISCORD_WEBHOOK_URL not set; skip")
        return 0

    now = datetime.now(timezone.utc)
    since = now - timedelta(minutes=WINDOW_MIN)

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
                    if t < since or delta == 0:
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

    if not lines:
        print("no movement; silent")
        return 0

    stamp = now.astimezone(JST).strftime("%m/%d %H:%M")
    content = f"📈 動きあり（{stamp} JST・過去{WINDOW_MIN}分）\n" + "\n".join(lines)
    if len(content) > 1900:
        content = content[:1900] + "\n…（以下省略）"

    req = urllib.request.Request(
        webhook,
        data=json.dumps({"content": content}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            print(f"sent: HTTP {resp.status}")
    except Exception as e:  # 通知失敗でワークフローを落とさない
        print(f"send failed: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
