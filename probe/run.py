"""シナリオを流して results/<名前>.json に保存する。

  TARGET=emulator python -m probe.run                 # 全サービス → results/emulator.json
  TARGET=aws      python -m probe.run kinesis athena  # サービスを選ぶ → results/aws.json
  RESULT_NAME=emulator-v1.0.382 TARGET=emulator python -m probe.run   # 保存名を変える（バージョンごとに残す）

選んだサービスの結果だけを書き換え、ほかのサービスの結果は残す。
"""
from __future__ import annotations

import datetime as dt
import importlib
import json
import os
import sys
import time
import traceback
from pathlib import Path

import boto3

from .core import TARGET, save

SCENARIOS = ["kinesis", "firehose", "glue", "athena", "s3tables", "emrserverless", "redshiftdata", "iam", "pipeline"]
RESULT_NAME = os.environ.get("RESULT_NAME", TARGET)


def main(argv: list[str]) -> int:
    names = argv or SCENARIOS
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        print(f"知らないシナリオ: {unknown}（使えるのは {SCENARIOS}）", file=sys.stderr)
        return 2
    out = Path(__file__).resolve().parent.parent / "results"
    path = out / f"{RESULT_NAME}.json"
    results = json.loads(path.read_text()) if path.exists() else {}
    results["_meta"] = {
        "target": TARGET,
        "ran_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "boto3": boto3.__version__,
        # エミュレータのバージョンは API からは取れないので、流す人が環境変数で渡す
        "emulator_version": os.environ.get("EMULATOR_VERSION", "") if TARGET == "emulator" else "",
    }
    for name in names:
        started = time.monotonic()
        print(f"[{TARGET}] {name} ...", flush=True)
        try:
            res = importlib.import_module(f"probe.scenarios.{name}").run()
        except Exception as e:  # noqa: BLE001  import の段階で落ちても、他のサービスは続ける
            res = {"calls": [], "checks": [], "crashed": f"{type(e).__name__}: {e} | {traceback.format_exc()[-800:]}"}
        res["elapsed_s"] = round(time.monotonic() - started, 1)
        results[name] = res
        save(results, out, RESULT_NAME)
        ok = sum(1 for c in res["checks"] if c["passed"])
        print(f"  calls={len(res['calls'])} checks={ok}/{len(res['checks'])} {res['elapsed_s']}s"
              + (f"  CRASHED: {res['crashed'][:200]}" if res.get("crashed") else "")
              + (f"  後片付けの失敗: {res['cleanup_errors']}" if res.get("cleanup_errors") else ""), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
