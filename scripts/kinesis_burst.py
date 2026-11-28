"""本物の Kinesis が、上限（1 シャード 1,000 件/秒、GetRecords 5 回/秒）を超え続けたとき、何秒目から断り始めるかを測る。

probe.run の Kinesis のシナリオでは、1 秒前後の突発では本物はスロットリングしなかった。
ここでは上限を超える速さで書き込みを 30 秒、読み出しを 10 秒続け、1 秒ごとの成功と失敗を数える。

  source scripts/env-aws.sh
  python scripts/kinesis_burst.py            # 結果は results/kinesis-burst.json にも保存する

1 シャードのストリームを 1 本作り、最後に必ず消す（名前は probe-burst-...）。
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

REGION = os.environ.get("AWS_REGION", "ap-northeast-1")
WRITE_SECONDS = 30
READ_SECONDS = 10
WRITERS = 8          # 同時に PutRecords を投げる数
BATCH = 500          # 1 回の PutRecords の件数（1 件 100 バイト）
READERS = 10         # 同時に GetRecords を投げる数

k = boto3.client("kinesis", config=Config(region_name=REGION, retries={"max_attempts": 1, "mode": "standard"},
                                         max_pool_connections=32))


def wait_ready(name: str) -> None:
    for _ in range(90):
        try:
            if k.describe_stream_summary(StreamName=name)["StreamDescriptionSummary"]["StreamStatus"] == "ACTIVE":
                k.list_shards(StreamName=name)  # ACTIVE 直後は ListShards がまだ見えないことがある
                return
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceNotFoundException":
                raise
        time.sleep(2)
    raise TimeoutError("ストリームが ACTIVE にならない")


def burst_write(name: str) -> list[dict]:
    """WRITE_SECONDS 秒、WRITERS 本で書き続け、1 秒ごとに受け付けた件数と断られた件数を数える。"""
    start = time.monotonic()
    per_sec: dict[int, dict[str, int]] = {}
    lock = threading.Lock()
    records = [{"Data": b"x" * 100, "PartitionKey": str(n)} for n in range(BATCH)]

    def writer(_):
        while (elapsed := time.monotonic() - start) < WRITE_SECONDS:
            sec = int(elapsed)
            try:
                r = k.put_records(StreamName=name, Records=records)
                ok, ng = BATCH - r["FailedRecordCount"], r["FailedRecordCount"]
            except ClientError:
                ok, ng = 0, BATCH
            with lock:
                d = per_sec.setdefault(sec, {"accepted": 0, "throttled": 0})
                d["accepted"] += ok
                d["throttled"] += ng

    with ThreadPoolExecutor(max_workers=WRITERS) as pool:
        list(pool.map(writer, range(WRITERS)))
    return [{"second": s, **per_sec[s]} for s in sorted(per_sec)]


def burst_read(name: str) -> list[dict]:
    """READ_SECONDS 秒、READERS 本で GetRecords を呼び続け、1 秒ごとに成功と断られた回数を数える。"""
    sid = k.list_shards(StreamName=name)["Shards"][0]["ShardId"]
    start = time.monotonic()
    per_sec: dict[int, dict[str, int]] = {}
    lock = threading.Lock()

    def reader(_):
        it = k.get_shard_iterator(StreamName=name, ShardId=sid, ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while (elapsed := time.monotonic() - start) < READ_SECONDS:
            sec = int(elapsed)
            try:
                r = k.get_records(ShardIterator=it, Limit=100)
                it = r.get("NextShardIterator") or it
                key = "ok"
            except ClientError as e:
                key = "throttled" if e.response["Error"]["Code"] == "ProvisionedThroughputExceededException" else "error"
            with lock:
                d = per_sec.setdefault(sec, {"ok": 0, "throttled": 0, "error": 0})
                d[key] += 1

    with ThreadPoolExecutor(max_workers=READERS) as pool:
        list(pool.map(reader, range(READERS)))
    return [{"second": s, **per_sec[s]} for s in sorted(per_sec)]


def main() -> int:
    name = f"probe-burst-{uuid.uuid4().hex[:8]}"
    print(f"region={REGION} stream={name}", flush=True)
    k.create_stream(StreamName=name, ShardCount=1, StreamModeDetails={"StreamMode": "PROVISIONED"})
    try:
        wait_ready(name)
        print(f"書き込み：{WRITERS} 本で {WRITE_SECONDS} 秒（上限は 1,000 件/秒）", flush=True)
        w = burst_write(name)
        print(" 秒 | 受け付け | 断られた")
        for x in w:
            print(f"{x['second']:3d} | {x['accepted']:8,d} | {x['throttled']:8,d}")
        first_w = next((x["second"] for x in w if x["throttled"]), None)
        print(f"最初に断られたのは {first_w} 秒目" if first_w is not None else "最後まで断られなかった", flush=True)

        print(f"\n読み出し：{READERS} 本で {READ_SECONDS} 秒（上限は 5 回/秒）", flush=True)
        r = burst_read(name)
        print(" 秒 | 成功 | 断られた | その他")
        for x in r:
            print(f"{x['second']:3d} | {x['ok']:4d} | {x['throttled']:8d} | {x['error']:6d}")
        first_r = next((x["second"] for x in r if x["throttled"]), None)
        print(f"最初に断られたのは {first_r} 秒目" if first_r is not None else "最後まで断られなかった", flush=True)

        out = Path(__file__).resolve().parent.parent / "results" / "kinesis-burst.json"
        out.parent.mkdir(exist_ok=True)
        out.write_text(json.dumps({"region": REGION, "write": w, "read": r,
                                   "writers": WRITERS, "batch": BATCH, "readers": READERS}, ensure_ascii=False, indent=2) + "\n")
        print(f"\n保存: {out}")
    finally:
        k.delete_stream(StreamName=name, EnforceConsumerDeletion=True)
        print(f"消しました: {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
