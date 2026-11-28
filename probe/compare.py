"""結果の JSON から、記事に貼る Markdown の対応マップ（results/map.md）を作る。

  python -m probe.compare
      results/emulator.json を表にする。results/aws.json があれば本物と比べる
  python -m probe.compare --baseline results/emulator-32b3cf3.json
      古いバージョンの結果と比べて、変わったところも出す

判定の言葉：
- 動く                : 本物と同じステータスで、応答の形（キーの一覧）も同じ
- 動くが応答の形が違う : どちらも成功だが、応答のキーに過不足がある
- 未実装（501）        : エミュレータが NotImplemented を返す
- エラーが違う         : どちらもエラーだが、ステータスかエラーコードが違う
- 本物だけ成功 / エミュレータだけ成功
本物の結果がないときは、「応答あり」「エラー」などエミュレータの応答だけで書く。
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SERVICE_TITLES = {
    "kinesis": "Kinesis Data Streams", "firehose": "Data Firehose", "glue": "Glue", "athena": "Athena",
    "s3tables": "S3 Tables", "emrserverless": "EMR Serverless", "redshiftdata": "Redshift Data API",
    "iam": "IAM の評価（権限のないロールで呼ぶ）",
    "pipeline": "通し（Kinesis → Firehose → S3 → Glue → Athena）",
}

OK = "動く"
DIFF = "動くが応答の形が違う"
NI = "未実装（501）"
ERR_DIFF = "エラーが違う"
EMU_ONLY_OK = "エミュレータだけ成功"
AWS_ONLY_OK = "本物だけ成功"
# 本物の結果がないとき
RESPONDED = "応答あり"
ERR_EXPECTED = "エラーを返す（想定どおり）"
ERR_MISSING = "エラーになるはずが成功"
ERR = "エラー"

PASS, LOUD, SILENT, NA = "✅", "❌", "⚠️", "—"


def pascal(op: str) -> str:
    return "".join(p.capitalize() for p in op.split("_"))


def collapse_calls(res: dict) -> dict[tuple[str, str | None], dict]:
    """同じ API を何度も呼んだ分（note=repeat）は最初の 1 回にまとめる。途中で結果が変わった回数も数える。"""
    rows: dict[tuple[str, str | None], dict] = {}
    for c in res.get("calls", []):
        key = (c["op"], None if c["note"] == "repeat" else c["note"])
        if key not in rows:
            rows[key] = dict(c, calls=1, flaky=0)
        else:
            rows[key]["calls"] += 1
            if c["status"] != rows[key]["status"]:
                rows[key]["flaky"] += 1
    return rows


def ok(c: dict | None) -> bool:
    return bool(c) and c["status"] is not None and 200 <= c["status"] < 300


def verdict(emu: dict | None, aws: dict | None, have_aws: bool) -> tuple[str, str]:
    """1 つの API 呼び出しの判定と補足を返す。"""
    if emu is None:
        return NA, "エミュレータ側では呼ばれなかった（前の手順が失敗）"
    if emu["status"] == 501:
        return NI, ""
    flaky = f"（{emu['calls']} 回中 {emu['flaky']} 回は別の結果）" if emu.get("flaky") else ""
    if not have_aws:
        if emu.get("expect_error"):
            return (ERR_MISSING, flaky) if ok(emu) else (ERR_EXPECTED, f"{emu['status']} {emu['error_code']}{flaky}")
        if ok(emu):
            return RESPONDED, flaky
        return ERR, f"{emu['status']} {emu['error_code']}: {(emu.get('error_message') or '')[:60]}{flaky}"
    if aws is None:
        return NA, "本物側では呼ばれなかった"
    if ok(emu) and ok(aws):
        missing = sorted(set(aws["shape"]) - set(emu["shape"]))
        extra = sorted(set(emu["shape"]) - set(aws["shape"]))
        if not missing and not extra:
            return OK, flaky
        parts = []
        if missing:
            parts.append("足りない: " + ", ".join(missing[:4]) + (" ほか" if len(missing) > 4 else ""))
        if extra:
            parts.append("余分: " + ", ".join(extra[:3]) + (" ほか" if len(extra) > 3 else ""))
        return DIFF, " / ".join(parts)
    if not ok(emu) and not ok(aws):
        if (emu["error_code"], emu["status"]) == (aws["error_code"], aws["status"]):
            return OK, f"どちらも {aws['status']} {aws['error_code']}"
        return ERR_DIFF, f"本物 {aws['status']} {aws['error_code']} / エミュレータ {emu['status']} {emu['error_code']}"
    if ok(emu):
        return EMU_ONLY_OK, f"本物 {aws['status']} {aws['error_code']}"
    return AWS_ONLY_OK, f"エミュレータ {emu['status']} {emu['error_code']}"


def mark(check: dict | None) -> str:
    if check is None or check["passed"] is None:
        return NA
    if check["passed"]:
        return PASS
    return SILENT if check.get("silent") else LOUD


# 本物の AWS で流して、ドキュメントから立てた期待値の方が外れた確認。
# 本物の結果を正解として、エミュレータが本物と同じ動きをしたかで判定し直す（理由も表に出す）。
REAL_CORRECTIONS: dict[str, tuple[str, str]] = {
    "書き込み上限（1,000 レコード/秒）を超えるとスロットリングされる": (
        LOUD, "本物は 1 秒前後の突発なら上限を超えても受け付けた。エミュレータは超えた分をすぐ断る（エミュレータの方が厳しい）"),
    "読み出し上限（GetRecords 5 回/秒）を超えるとスロットリングされる": (
        PASS, "本物も 1 秒以内の 20 回ではスロットリングしなかった（エミュレータと同じ）"),
    "BatchGetPartition が、ある 2 件を返し、ない 1 件を UnprocessedKeys に入れる": (
        PASS, "本物も、ない 1 件は UnprocessedKeys に入れず返さないだけ（エミュレータと同じ）"),
}


def judge(emu: dict | None, aws: dict | None) -> tuple[str, str]:
    """本物の結果があれば本物を正解にして、エミュレータの確認を判定する。戻り値は (記号, 理由)。"""
    if emu is None:
        return NA, ""
    if aws is None or aws["passed"] is None or aws["passed"]:
        return mark(emu), ""  # 本物が期待どおり（＝期待値が正しい）か、本物で確かめられなかった
    if emu["name"] in REAL_CORRECTIONS:
        return REAL_CORRECTIONS[emu["name"]]
    return NA, "本物でも期待と違った（判定を決めていない）"


def cell(text: str) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")[:110]


def tally(res: dict, aws: dict | None = None) -> dict:
    """aws を渡すと、本物を正解にした判定で数える。"""
    a = {c["name"]: c for c in (aws or {}).get("checks", [])}
    marks = [judge(c, a.get(c["name"]))[0] if aws else mark(c) for c in res.get("checks", [])]
    calls = collapse_calls(res)
    return {
        "calls": len(calls),
        "ni": sum(1 for c in calls.values() if c["status"] == 501),
        "checks": len(marks),
        "passed": marks.count(PASS),
        "loud": marks.count(LOUD),
        "silent": marks.count(SILENT),
        "skipped": marks.count(NA),
    }


def service_section(svc: str, title: str, emu: dict, aws: dict | None) -> list[str]:
    e_rows = collapse_calls(emu)
    a_rows = collapse_calls(aws) if aws else {}
    keys = list(e_rows) + [k for k in a_rows if k not in e_rows]
    lines = [f"### {title}", ""]
    if emu.get("crashed"):
        lines += [f"> シナリオが途中で止まった：`{cell(emu['crashed'])}`", ""]
    if keys:
        lines += ["| API | 条件 | 判定 | 補足 |", "|---|---|---|---|"]
        for key in keys:
            v, detail = verdict(e_rows.get(key), a_rows.get(key), aws is not None)
            lines.append(f"| {pascal(key[0])} | {key[1] or ''} | {v} | {cell(detail)} |")
        lines.append("")
    checks_a = {c["name"]: c for c in (aws or {}).get("checks", [])}
    if emu.get("checks"):
        lines += ["**動いたかの確認**", ""]
        if aws:
            lines += ["| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |", "|---|---|---|---|---|"]
            for c in emu["checks"]:
                a = checks_a.get(c["name"])
                v, why = judge(c, a)
                lines.append(f"| {c['name']} | {v} | {cell(c['detail'])} | {cell(a['detail']) if a else '（本物では未確認）'} | {cell(why)} |")
        else:
            lines += ["| 確認 | エミュレータ | 値 |", "|---|---|---|"]
            for c in emu["checks"]:
                lines.append(f"| {c['name']} | {mark(c)} | {cell(c['detail'])} |")
        lines.append("")
    return lines


def version_diff(new_all: dict, old_all: dict) -> list[str]:
    """2 つのエミュレータの結果で、判定が変わった確認と API を並べる。"""
    new_v = new_all.get("_meta", {}).get("emulator_version") or "新"
    old_v = old_all.get("_meta", {}).get("emulator_version") or "旧"
    lines = [f"## バージョン間の変化（{old_v} → {new_v}）", ""]
    rows = []
    for svc, title in SERVICE_TITLES.items():
        new, old = new_all.get(svc), old_all.get(svc)
        if not new or not old:
            continue
        old_checks = {c["name"]: c for c in old["checks"]}
        for c in new["checks"]:
            o = old_checks.get(c["name"])
            if o is not None and mark(o) != mark(c):
                rows.append(f"| {title} | {c['name']} | {mark(o)} {cell(o['detail'])[:50]} | {mark(c)} {cell(c['detail'])[:50]} |")
        old_calls, new_calls = collapse_calls(old), collapse_calls(new)
        for key, c in new_calls.items():
            o = old_calls.get(key)
            if o is not None and (o["status"] == 501) != (c["status"] == 501):
                was = NI if o["status"] == 501 else f"{o['status']}"
                now = NI if c["status"] == 501 else f"{c['status']}"
                rows.append(f"| {title} | API: {pascal(key[0])} {key[1] or ''} | {was} | {now} |")
    if not rows:
        return lines + ["変化なし。", ""]
    return lines + ["| サービス | 確認 / API | 旧 | 新 |", "|---|---|---|---|"] + rows + [""]


def build(emu_path: Path, aws_path: Path | None, baseline_path: Path | None) -> str:
    emu_all = json.loads(emu_path.read_text())
    aws_all = json.loads(aws_path.read_text()) if aws_path and aws_path.exists() else None
    meta = emu_all.get("_meta", {})
    out = ["# 対応マップ", "",
           f"- エミュレータ: {meta.get('emulator_version') or '不明'}（{meta.get('ran_at', '')} に実行、boto3 {meta.get('boto3', '')}）",
           f"- 本物の AWS: {'比較あり（' + aws_all.get('_meta', {}).get('ran_at', '') + ' に実行）' if aws_all else '比較なし（エミュレータの結果だけ）'}",
           ("- 判定: 本物の AWS の結果を正解にして、エミュレータが同じ動きをしたか" if aws_all else "- 判定: 公式ドキュメントから立てた期待値と比べた"),
           f"- 記号: {PASS} 期待どおり / {LOUD} 期待と違う（エラーや未実装で気づける） / {SILENT} 期待と違う（成功として返るので気づきにくい） / {NA} 確かめられなかった",
           "", "## サマリ", "",
           "| サービス | 呼んだ API | 未実装（501） | 確認 | ✅ | ❌ | ⚠️ | — |", "|---|---|---|---|---|---|---|---|"]
    total = Counter()
    body: list[str] = []
    for svc, title in SERVICE_TITLES.items():
        emu = emu_all.get(svc)
        if not emu:
            continue
        t = tally(emu, (aws_all or {}).get(svc)) if aws_all else tally(emu)
        total.update(t)
        out.append(f"| {title} | {t['calls']} | {t['ni']} | {t['checks']} | {t['passed']} | {t['loud']} | {t['silent']} | {t['skipped']} |")
        body += service_section(svc, title, emu, (aws_all or {}).get(svc))
    out.append(f"| **合計** | {total['calls']} | {total['ni']} | {total['checks']} | {total['passed']} | {total['loud']} | {total['silent']} | {total['skipped']} |")
    out.append("")
    if baseline_path and baseline_path.exists():
        out += version_diff(emu_all, json.loads(baseline_path.read_text()))
    return "\n".join(out + ["## サービスごとの結果", ""] + body)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--emulator", type=Path, default=ROOT / "results/emulator.json")
    ap.add_argument("--aws", type=Path, default=ROOT / "results/aws.json")
    ap.add_argument("--baseline", type=Path, default=None, help="比べたい古いエミュレータの結果")
    ap.add_argument("--out", type=Path, default=ROOT / "results/map.md")
    args = ap.parse_args()
    md = build(args.emulator, args.aws, args.baseline)
    args.out.write_text(md + "\n")
    print(md)


if __name__ == "__main__":
    main()
