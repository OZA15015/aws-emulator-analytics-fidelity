"""記事と README の数字が、results/ の JSON と合っているかを確かめる。

  python scripts/check_article.py

記事の数字は本文から読み取って照合する（記事を直したら、ここが追従できているかも確かめる）。
"""
from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from probe.compare import SERVICE_TITLES, collapse_calls, mark, tally  # noqa: E402

new = json.loads((ROOT / "results/emulator.json").read_text())
old = json.loads((ROOT / "results/emulator-v1.0.382.json").read_text())
aws = json.loads((ROOT / "results/aws.json").read_text())
burst = json.loads((ROOT / "results/kinesis-burst.json").read_text())
article = (ROOT / "article.md").read_text()
readme = (ROOT / "README.md").read_text()
errors: list[str] = []


def expect(label: str, actual, stated) -> None:
    mark = "ok" if actual == stated else "NG"
    print(f"[{mark}] {label}: 結果 {actual} / 文書 {stated}")
    if actual != stated:
        errors.append(label)


def table_row(text: str, first_cell: str) -> list[int]:
    m = re.search(rf"^\| \**{re.escape(first_cell)}\** \|(.+)\|$", text, re.M)
    return [int(x) for x in re.findall(r"\d+", m.group(1).replace("**", ""))] if m else []


def found(pattern: str, groups: int = 1):
    """記事の本文から数字を読む。見つからなければ None（照合は NG になる）。"""
    m = re.search(pattern, article)
    if not m:
        return None
    vals = tuple(int(g.replace(",", "")) for g in m.groups())
    return vals[0] if groups == 1 else vals


# 1) サマリの表
#   記事：確認 / ✅ / ❌ / ⚠️ の4列。README：全7列
ARTICLE_ROWS = {"kinesis": "Kinesis Data Streams", "firehose": "Data Firehose", "glue": "Glue", "athena": "Athena",
                "s3tables": "S3 Tables", "emrserverless": "EMR Serverless", "redshiftdata": "Redshift Data API",
                "iam": "IAM の評価", "pipeline": "通し（Kinesis → Athena）"}
ARTICLE_COLS = ["checks", "passed", "loud", "silent"]
total = dict.fromkeys(["calls", "ni", "checks", "passed", "loud", "silent", "skipped"], 0)
for svc in SERVICE_TITLES:
    t = tally(new[svc], aws[svc])  # 本物を正解にした判定
    for k in total:
        total[k] += t[k]
    expect(f"記事のサマリ {svc}", [t[k] for k in ARTICLE_COLS], table_row(article, ARTICLE_ROWS[svc]))
    expect(f"README のサマリ {svc}", [t[k] for k in total], table_row(readme, SERVICE_TITLES[svc]))
expect("記事のサマリ 合計", [total[k] for k in ARTICLE_COLS], table_row(article, "合計"))
expect("README のサマリ 合計", list(total.values()), table_row(readme, "合計"))

# 2) 本文の数字
expect("タイトルの 7 サービス・160 項目", (7, total["checks"]), found(r"分析系(\d+)サービスを(\d+)項目", 2))
expect("呼んだ API と 501", (total["calls"], total["ni"]), found(r"呼んだ API は(\d+)個で、未実装（501）は(\d+)個", 2))

elapsed = sum(v["elapsed_s"] for k, v in new.items() if k != "_meta")
ms = [c["elapsed_ms"] for k, v in new.items() if k != "_meta" for c in v["calls"]]
expect("全シナリオの時間（分、四捨五入）", round(elapsed / 60), found(r"エミュレータで約(\d+)分"))
expect("API の応答の中央値（ミリ秒）", round(statistics.median(ms)), found(r"中央値(\d+)ミリ秒"))

thr = next(c for c in new["kinesis"]["checks"] if "書き込み上限" in c["name"])
expect("Kinesis：エミュレータが断った件数",
       int(re.search(r"失敗 (\d+) 件", thr["detail"]).group(1)), found(r"エミュレータは[\d.]+秒で([\d,]+)件をすぐに断りました"))
athr = next(c for c in aws["kinesis"]["checks"] if "書き込み上限" in c["name"])
expect("Kinesis：本物が断った件数", int(re.search(r"失敗 (\d+) 件", athr["detail"]).group(1)), 0 if "1件も断りませんでした" in article else None)
w = burst["write"]
expect("Kinesis：本物の最初の 1 秒に受け付けた件数", w[0]["accepted"], found(r"最初の1秒で上限の約\d+倍（([\d,]+)件）"))
expect("Kinesis：本物の 30 秒の平均（50 件単位）", round(sum(x["accepted"] for x in w) / len(w) / 50) * 50, found(r"30秒の平均は約([\d,]+)件/秒"))
expect("本物の全シナリオの時間（分）", round(sum(v["elapsed_s"] for k, v in aws.items() if k != "_meta") / 60), found(r"本物では約(\d+)分"))

firehose = tally(new["firehose"], aws["firehose"])
expect("Firehose の全項目が期待どおり", (firehose["checks"], firehose["passed"]), (found(r"Firehose は \*\*(\d+)項目すべて"),) * 2)

dialect = [c for c in new["athena"]["checks"] if c["name"].startswith("方言")]
expect("Athena の方言（試した数, 失敗）", (len(dialect), sum(1 for c in dialect if not c["passed"])), found(r"試した(\d+)種類のうち(\d+)種類", 2))

silent = {svc: tally(new[svc], aws[svc])["silent"] for svc in SERVICE_TITLES}
expect("Redshift Data の ⚠️", silent["redshiftdata"], found(r"などの ⚠️ が(\d+)つ"))

# 3) バージョン間の変化
ni_old = sum(tally(old[s])["ni"] for s in SERVICE_TITLES)
expect("501 の数（旧 → 新）", (ni_old, total["ni"]), found(r"未実装（501）の API \| (\d+)個 \| \*\*(\d+)個", 2))
changed_checks = changed_api = 0
for svc in SERVICE_TITLES:
    o = {c["name"]: c for c in old[svc]["checks"]}
    for c in new[svc]["checks"]:
        if c["name"] in o and mark(o[c["name"]]) != mark(c):
            changed_checks += 1
    oc, nc = collapse_calls(old[svc]), collapse_calls(new[svc])
    changed_api += sum(1 for k, c in nc.items() if k in oc and (oc[k]["status"] == 501) != (c["status"] == 501))
expect("変わった箇所の合計（確認 + API）", changed_checks + changed_api, found(r"2週間で結果が(\d+)か所変わっていました"))

print("\n" + ("すべて一致" if not errors else f"不一致 {len(errors)} 件: {errors}"))
sys.exit(1 if errors else 0)
