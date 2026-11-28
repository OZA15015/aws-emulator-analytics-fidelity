"""Kinesis Data Streams：作成 → 書き込み → 読み出し → シャード分割 → 拡張ファンアウト → 削除。

「動いたか」の確認：
- 書いたレコードが全部読めるか、同じパーティションキーのレコードが書いた順に読めるか
- パーティションキーの MD5（または ExplicitHashKey）で決まるシャードに、レコードが入っているか
- UpdateShardCount のあと、親シャードを読み切ると ChildShards が返るか（コンシューマが子に進むための情報）
- シャードの上限（書き込み 1,000 レコード/秒、読み出し 5 回/秒）を超えたときにスロットリングされるか
"""
from __future__ import annotations

import hashlib
import time
from concurrent.futures import ThreadPoolExecutor

from botocore.exceptions import ClientError

from ..core import Recorder, client, run_scenario, short_id, timeout_for


def shard_for(partition_key: str, shards: list[dict]) -> str:
    """本物と同じ計算：パーティションキーの MD5（128 ビット整数）が入るハッシュ範囲のシャード。"""
    h = int(hashlib.md5(partition_key.encode()).hexdigest(), 16)
    for s in shards:
        r = s["HashKeyRange"]
        if int(r["StartingHashKey"]) <= h <= int(r["EndingHashKey"]):
            return s["ShardId"]
    return "?"


def _is_open(shard: dict) -> bool:
    return "EndingSequenceNumber" not in shard["SequenceNumberRange"]


def _wait_active(rec: Recorder, k, name: str, seconds: int) -> tuple[bool, str]:
    def active():
        r = k.describe_stream_summary(StreamName=name)["StreamDescriptionSummary"]
        return r["StreamStatus"] == "ACTIVE", r["StreamStatus"]

    return rec.wait_for("ACTIVE", active, timeout_for(seconds))


def _wait_listable(rec: Recorder, k, name: str) -> None:
    """本物は ACTIVE になった直後、ListShards がまだ ResourceNotFound を返すことがあるので、見えるまで待つ。"""
    def listable():
        try:
            k.list_shards(StreamName=name)
            return True, ""
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                return False, "ResourceNotFound"
            raise
    rec.wait_for("ListShards", listable, timeout_for(60), interval=2)


def _routing_and_order(rec: Recorder, k, name: str) -> list[dict]:
    _wait_listable(rec, k, name)
    shards_resp = rec.call(k, "list_shards", StreamName=name)
    shards = shards_resp["Shards"] if shards_resp else []

    # 書き込み：キーを 20 種類、各キー 5 件。半分は PutRecord、半分は PutRecords
    sent: dict[str, list[str]] = {}
    for i in range(10):
        pk = f"session-{i}"
        for j in range(5):
            data = f"{pk}:{j}"
            r = rec.call(k, "put_record", note=None if (i, j) == (0, 0) else "repeat",
                         StreamName=name, Data=data.encode(), PartitionKey=pk)
            if r:
                sent.setdefault(pk, []).append(data)
    batch = [{"Data": f"session-{i}:{j}".encode(), "PartitionKey": f"session-{i}"}
             for i in range(10, 20) for j in range(5)]
    r = rec.call(k, "put_records", StreamName=name, Records=batch)
    if r:
        rec.check("PutRecords の FailedRecordCount が 0", r.get("FailedRecordCount") == 0, str(r.get("FailedRecordCount")))
        for e in batch:
            sent.setdefault(e["PartitionKey"], []).append(e["Data"].decode())

    # 読み出し：全シャードを TRIM_HORIZON から読む
    got: dict[str, list[tuple[str, str]]] = {}  # pk -> [(shard, data)]
    total = 0
    for s in shards:
        first = s is shards[0]
        it = rec.call(k, "get_shard_iterator", note=None if first else "repeat",
                      StreamName=name, ShardId=s["ShardId"], ShardIteratorType="TRIM_HORIZON")
        iterator = it["ShardIterator"] if it else None
        for _ in range(5):
            if not iterator:
                break
            gr = rec.call(k, "get_records", note=None if first else "repeat", ShardIterator=iterator, Limit=1000)
            if not gr:
                break
            for record in gr["Records"]:
                got.setdefault(record["PartitionKey"], []).append((s["ShardId"], record["Data"].decode()))
                total += 1
            iterator = gr.get("NextShardIterator")
            if not gr["Records"]:
                break
            time.sleep(0.25)  # 本物の読み出し上限（1 シャード 5 回/秒）を超えないように

    expected_total = sum(len(v) for v in sent.values())
    rec.check("書いたレコードが全部読める", total == expected_total, f"{total}/{expected_total}")
    wrong = {pk for pk, rows in got.items() for sh, _ in rows if sh != shard_for(pk, shards)}
    rec.check("パーティションキーの MD5 で決まるシャードに入る", not wrong if got else None, f"ずれたキー {len(wrong)} 種類")
    order_ok = all([d for _, d in got.get(pk, [])] == v for pk, v in sent.items()) if got else None
    rec.check("同じキーのレコードが書いた順に読める", order_ok, "")

    # ExplicitHashKey：パーティションキーの MD5 を無視して、指定したハッシュ値のシャードに入るか
    if len(shards) >= 2:
        target = shards[1]
        r = rec.call(k, "put_record", note="ExplicitHashKey", StreamName=name, Data=b"explicit", PartitionKey="session-0",
                     ExplicitHashKey=target["HashKeyRange"]["StartingHashKey"])
        if r:
            rec.check("ExplicitHashKey で指定したシャードに入る", r["ShardId"] == target["ShardId"],
                      f"{r['ShardId']}（期待 {target['ShardId']}）", silent=True)

    if shards:
        rec.call(k, "get_shard_iterator", note="LATEST", StreamName=name, ShardId=shards[0]["ShardId"], ShardIteratorType="LATEST")
        it = rec.call(k, "get_shard_iterator", note="AT_TIMESTAMP", StreamName=name, ShardId=shards[0]["ShardId"],
                      ShardIteratorType="AT_TIMESTAMP", Timestamp=time.time() - 3600)
        if it:
            gr = k.get_records(ShardIterator=it["ShardIterator"], Limit=1000)
            rec.check("AT_TIMESTAMP（1 時間前）から読むと全件返る", len(gr["Records"]) > 0, f"{len(gr['Records'])} 件",
                      silent=True)
    return shards


def _resharding(rec: Recorder, k, name: str, before: list[dict]) -> None:
    if not rec.call(k, "update_shard_count", StreamName=name, TargetShardCount=4, ScalingType="UNIFORM_SCALING"):
        return
    ok, detail = _wait_active(rec, k, name, 300)
    rec.check("UpdateShardCount のあと ACTIVE に戻る", ok, detail)
    after = rec.call(k, "list_shards", note="分割後", StreamName=name)
    if not after:
        return
    shards = after["Shards"]
    open_shards = [s for s in shards if _is_open(s)]
    children = [s for s in shards if s.get("ParentShardId")]
    rec.check("分割後に開いているシャードが 4 本", len(open_shards) == 4, f"{len(open_shards)} 本 / 全 {len(shards)} 本")
    rec.check("子シャードに ParentShardId が付く", len(children) == 4, f"{len(children)} 本")
    # 子のハッシュ範囲を合わせると、親の範囲をすき間なく覆うか（キーの行き先が変わらず決まるか）
    covered = sorted((int(s["HashKeyRange"]["StartingHashKey"]), int(s["HashKeyRange"]["EndingHashKey"])) for s in open_shards)
    gapless = bool(covered) and covered[0][0] == 0 and covered[-1][1] == 2**128 - 1 and all(
        covered[i][1] + 1 == covered[i + 1][0] for i in range(len(covered) - 1))
    rec.check("開いているシャードのハッシュ範囲が 0〜2^128-1 をすき間なく覆う", gapless, f"{len(covered)} 範囲", silent=True)

    # 親シャードを読み切ると、NextShardIterator が無くなり ChildShards が返る（KCL などが子に進む合図）
    parent = before[0]
    it = k.get_shard_iterator(StreamName=name, ShardId=parent["ShardId"], ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    ended, child_ids = False, []
    for _ in range(120):  # 本物は閉じたシャードの終わりに着くまで、空の応答が何回も続くことがある
        gr = rec.call(k, "get_records", note="repeat", ShardIterator=it, Limit=1000)
        if not gr:
            break
        child_ids = [c["ShardId"] for c in gr.get("ChildShards", [])]
        it = gr.get("NextShardIterator")
        if not it:
            ended = True
            break
        time.sleep(0.25)
    rec.check("閉じた親シャードを読み切ると NextShardIterator が無くなる", ended, "", silent=True)
    expected_children = sorted(s["ShardId"] for s in children if s["ParentShardId"] == parent["ShardId"])
    rec.check("読み切ったときに ChildShards が返る", sorted(child_ids) == expected_children and bool(child_ids),
              ",".join(child_ids) or "なし", silent=True)

    # 分割後に書いたレコードは、新しいハッシュ範囲で決まる子シャードに入るか
    expected = shard_for("session-0", open_shards)
    started, got = time.monotonic(), None
    for _ in range(12):  # 本物は ACTIVE に戻った直後、まだ親シャードに入ることがあるので、切り替わるまでの時間も測る
        r = rec.call(k, "put_record", note="repeat", StreamName=name, Data=b"after-reshard", PartitionKey="session-0")
        if not r:
            break
        got = r["ShardId"]
        if got == expected:
            break
        time.sleep(5)
    if got:
        rec.check("分割後の書き込みが、新しい範囲で決まる子シャードに入る", got == expected,
                  f"{got}（ACTIVE から {time.monotonic() - started:.0f} 秒後）", silent=True)


def _limits(rec: Recorder, k) -> None:
    """1 シャードのストリームで、本物の上限を超える操作をする（上限の値は公式ドキュメントのクォータ）。"""
    name = f"probe-limit-{short_id()}"
    if not rec.call(k, "create_stream", note="1 シャード（上限の確認用）", StreamName=name, ShardCount=1):
        return
    rec.defer(lambda: k.delete_stream(StreamName=name))
    if not _wait_active(rec, k, name, 120)[0]:
        return

    # 書き込み：1 シャード 1,000 レコード/秒。500 件 × 10 回 = 5,000 件を続けて書く
    # 1 本ずつ順に投げると、本物では通信の待ちで上限を超える速さが出ないので、10 本を同時に投げる
    def put_batch(_):
        try:
            r = k.put_records(StreamName=name, Records=[{"Data": b"x" * 100, "PartitionKey": str(n)} for n in range(500)])
            return r["FailedRecordCount"], {x["ErrorCode"] for x in r["Records"] if "ErrorCode" in x}
        except ClientError as e:  # リクエストごと拒否される場合
            return 500, {e.response["Error"]["Code"]}
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(put_batch, range(10)))
    elapsed = time.monotonic() - started
    failed = sum(f for f, _ in results)
    codes = set().union(*(c for _, c in results))
    rate = int(5000 / elapsed) if elapsed else 0
    rec.check("書き込み上限（1,000 レコード/秒）を超えるとスロットリングされる", failed > 0,
              f"{elapsed:.1f} 秒で 5,000 件（{rate:,} 件/秒）、失敗 {failed} 件 {','.join(sorted(codes))}".strip(), silent=True)

    # 読み出し：1 シャード GetRecords 5 回/秒。20 回続けて呼ぶ
    sid = k.list_shards(StreamName=name)["Shards"][0]["ShardId"]
    it = k.get_shard_iterator(StreamName=name, ShardId=sid, ShardIteratorType="LATEST")["ShardIterator"]
    def get_once(_):
        try:
            k.get_records(ShardIterator=it, Limit=1)
            return 0
        except ClientError as e:
            return 1 if e.response["Error"]["Code"] == "ProvisionedThroughputExceededException" else 0
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=20) as pool:  # 20 回を同時に投げる
        throttled = sum(pool.map(get_once, range(20)))
    elapsed = time.monotonic() - started
    rec.check("読み出し上限（GetRecords 5 回/秒）を超えるとスロットリングされる", throttled > 0,
              f"{elapsed:.2f} 秒で 20 回、スロットリング {throttled} 回", silent=True)

    # 1 レコードの上限（既定 1 MiB）を超える書き込み
    rec.call(k, "put_record", note="1 MiB を超えるレコード", expect_error=True, StreamName=name,
             Data=b"x" * (1024 * 1024 + 1), PartitionKey="big")


def scenario(rec: Recorder) -> None:
    k = client("kinesis")
    name = f"probe-{short_id()}"

    rec.call(k, "describe_stream_summary", note="存在しないストリーム", expect_error=True, StreamName=f"missing-{short_id()}")
    if rec.call(k, "create_stream", StreamName=name, ShardCount=2, StreamModeDetails={"StreamMode": "PROVISIONED"}) is None:
        return
    # 最後に自分で消すので、片付けの時点で DELETING（ResourceInUse）なら問題ない
    rec.defer(lambda: k.delete_stream(StreamName=name, EnforceConsumerDeletion=True), ignore=("ResourceInUseException",))
    ok, detail = _wait_active(rec, k, name, 120)
    rec.check("CreateStream のあと ACTIVE になる", ok, detail)
    summ = rec.call(k, "describe_stream_summary", StreamName=name)
    arn = summ["StreamDescriptionSummary"]["StreamARN"] if summ else None
    rec.call(k, "describe_stream", StreamName=name)

    shards = _routing_and_order(rec, k, name)
    if shards:
        _resharding(rec, k, name, shards)

    # 保持期間・タグ・暗号化
    rec.call(k, "increase_stream_retention_period", StreamName=name, RetentionPeriodHours=48)
    if _wait_active(rec, k, name, 60)[0]:
        rec.call(k, "add_tags_to_stream", StreamName=name, Tags={"probe": "true"})
        rec.call(k, "list_tags_for_stream", StreamName=name)
        rec.call(k, "start_stream_encryption", StreamName=name, EncryptionType="KMS", KeyId="alias/aws/kinesis")
        _wait_active(rec, k, name, 120)

    # 拡張ファンアウト（EFO）
    if arn:
        c = rec.call(k, "register_stream_consumer", StreamARN=arn, ConsumerName="probe-consumer")
        if c:
            consumer_arn = c["Consumer"]["ConsumerARN"]

            def consumer_active():
                st = k.describe_stream_consumer(ConsumerARN=consumer_arn)["ConsumerDescription"]["ConsumerStatus"]
                return st == "ACTIVE", st

            rec.wait_for("consumer", consumer_active, timeout_for(60))
            rec.call(k, "describe_stream_consumer", ConsumerARN=consumer_arn)
            open_id = next((s["ShardId"] for s in k.list_shards(StreamName=name)["Shards"] if _is_open(s)), None)
            sub = rec.call(k, "subscribe_to_shard", ConsumerARN=consumer_arn, ShardId=open_id,
                           StartingPosition={"Type": "TRIM_HORIZON"})
            if sub:
                try:
                    ev = next(iter(sub["EventStream"]))
                    rec.check("SubscribeToShard でイベントが届く", "SubscribeToShardEvent" in ev, next(iter(ev)))
                except Exception as e:  # noqa: BLE001
                    rec.check("SubscribeToShard でイベントが届く", False, type(e).__name__)
            else:
                last = rec.calls[-1]
                rec.check("SubscribeToShard でイベントが届く", False, f"{last.status} {last.error_code}")
            rec.call(k, "deregister_stream_consumer", StreamARN=arn, ConsumerName="probe-consumer")

    # オンデマンドモード
    od = f"probe-od-{short_id()}"
    if rec.call(k, "create_stream", note="オンデマンド", StreamName=od, StreamModeDetails={"StreamMode": "ON_DEMAND"}):
        rec.defer(lambda: k.delete_stream(StreamName=od))
        if _wait_active(rec, k, od, 120)[0]:
            n = k.describe_stream_summary(StreamName=od)["StreamDescriptionSummary"]["OpenShardCount"]
            rec.check("オンデマンドのストリームが 4 シャードで始まる", n == 4, f"{n} 本", silent=True)

    _limits(rec, k)
    rec.call(k, "delete_stream", StreamName=name, EnforceConsumerDeletion=True)


def run() -> dict:
    return run_scenario("kinesis", scenario)
