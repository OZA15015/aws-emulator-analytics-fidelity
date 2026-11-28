"""例：同じセッションのイベントを、必ず同じシャードに・書いた順に流すプロデューサ。

セッション単位で状態を持つコンシューマ（ステートフルなストリーム処理）は、
「同じセッションのレコードが同じシャードに入り、順序が保たれる」ことを前提にしている。

PutRecords は 1 回の呼び出しの中での順序を保証しない。途中の 1 件だけがスロットリングで失敗し、
後ろのレコードは成功する、ということが起きる。そこで、1 回の PutRecords に入れるのは
「各セッションの先頭の 1 件」だけにして、成功したセッションだけ次のレコードに進める。
"""
from __future__ import annotations

import time
from collections import deque

MAX_BATCH = 500  # PutRecords の 1 回あたりの上限


class SessionRouter:
    def __init__(self, kinesis, stream: str, max_rounds_without_progress: int = 5, backoff: float = 0.2):
        self.kinesis, self.stream = kinesis, stream
        self.max_stall, self.backoff = max_rounds_without_progress, backoff

    def send(self, events: list[dict]) -> int:
        """events は {"session": str, "data": bytes} の並び。書けた件数を返す。"""
        queues: dict[str, deque[bytes]] = {}
        for e in events:
            queues.setdefault(e["session"], deque()).append(e["data"])
        written, stalled = 0, 0
        while queues:
            heads = list(queues)[:MAX_BATCH]
            resp = self.kinesis.put_records(
                StreamName=self.stream, Records=[{"Data": queues[s][0], "PartitionKey": s} for s in heads])
            progressed = 0
            for session, result in zip(heads, resp["Records"], strict=True):
                if "ErrorCode" in result:
                    continue  # 先頭を残す。このセッションの後ろのレコードは、先頭が書けるまで送らない
                queues[session].popleft()
                progressed += 1
                if not queues[session]:
                    del queues[session]
            written += progressed
            stalled = 0 if progressed else stalled + 1
            if stalled >= self.max_stall:
                raise RuntimeError(f"{sum(len(q) for q in queues.values())} 件を書けなかった")
            if progressed < len(heads):
                time.sleep(self.backoff * (2 ** stalled))
        return written
