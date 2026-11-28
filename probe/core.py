"""
AWS Emulator と本物の AWS に同じ API 呼び出しを流し、結果を記録するための共通部品。

- 接続先は環境変数 TARGET で切り替える（emulator / aws）
- 1 回の API 呼び出しごとに、HTTP ステータス・エラーコード・応答のキー一覧・所要時間を記録する
- 「受け付けたか」だけでなく「本当に動いたか」は check() で別に記録する
"""
from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Any, Callable

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

TARGET = os.environ.get("TARGET", "emulator")
# エミュレータはどのリージョンも受け付けるが、リージョンごとにリソースを分けないので us-east-1 に固定する。
# 本物側は AWS_REGION で選べる（env-aws.sh の既定は東京）
REGION = "us-east-1" if TARGET == "emulator" else os.environ.get("AWS_REGION", "us-east-1")

# 応答の中で、比べても意味がない（毎回変わる）キー
VOLATILE_KEYS = {"ResponseMetadata"}


def _client_config() -> Config:
    return Config(
        region_name=REGION,
        retries={"max_attempts": 1, "mode": "standard"},  # 再試行で差が隠れないようにする
        read_timeout=30,
        connect_timeout=5,
        s3={"addressing_style": "path"},
    )


def client(service: str):
    return boto3.client(service, config=_client_config())


def short_id() -> str:
    return uuid.uuid4().hex[:8]


def key_shape(obj: Any, prefix: str = "", depth: int = 0) -> list[str]:
    """応答の「形」をキーのパスの一覧にする（値は比べない）。リストは先頭要素だけ見る。"""
    if depth > 4:
        return []
    keys: list[str] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in VOLATILE_KEYS:
                continue
            path = f"{prefix}.{k}" if prefix else k
            keys.append(path)
            keys.extend(key_shape(v, path, depth + 1))
    elif isinstance(obj, list) and obj:
        keys.extend(key_shape(obj[0], f"{prefix}[]", depth + 1))
    return keys


@dataclass
class Call:
    service: str
    op: str
    status: int | None
    error_code: str | None
    error_message: str | None
    elapsed_ms: int
    shape: list[str] = field(default_factory=list)
    note: str | None = None
    expect_error: bool = False  # 本物でもエラーになるはずの呼び出し（存在しないリソースなど）


@dataclass
class Check:
    service: str
    name: str
    passed: bool | None  # None = 確かめられなかった（前の手順が失敗など）
    detail: str
    # 期待と違ったときの出方。True = エラーにならず、違う結果が「成功」として返った（気づきにくい）
    silent: bool = False


class Recorder:
    def __init__(self, service: str):
        self.service = service
        self.calls: list[Call] = []
        self.checks: list[Check] = []
        self._cleanups: list[tuple[Callable[[], Any], tuple[str, ...]]] = []

    def defer(self, fn: Callable[[], Any], ignore: tuple[str, ...] = ()) -> None:
        """後片付けを登録する。シナリオが途中で落ちても、登録の逆順で必ず実行される。

        すでに消えている（NotFound）場合は無視する。ほかに無視してよいエラーコードは ignore で渡す。
        """
        self._cleanups.append((fn, ignore))

    def run_cleanups(self) -> list[str]:
        errors = []
        while self._cleanups:
            fn, ignore = self._cleanups.pop()
            try:
                fn()
            except ClientError as e:
                code = e.response.get("Error", {}).get("Code", "")
                if "NotFound" not in code and "NoSuch" not in code and code not in ignore:
                    errors.append(f"{code}: {str(e)[:120]}")
            except Exception as e:  # noqa: BLE001  片付けの失敗で他の片付けを止めない
                errors.append(f"{type(e).__name__}: {str(e)[:120]}")
        return errors

    def call(self, svc_client, op: str, note: str | None = None, expect_error: bool = False, **params) -> dict | None:
        """API を 1 回呼んで記録する。失敗しても例外は投げず None を返す。"""
        started = time.monotonic()
        try:
            resp = getattr(svc_client, op)(**params)
            elapsed = int((time.monotonic() - started) * 1000)
            body = {k: v for k, v in resp.items() if k != "ResponseMetadata"}
            # StreamingBody などは形だけ見る
            self.calls.append(Call(self.service, op, resp["ResponseMetadata"]["HTTPStatusCode"],
                                   None, None, elapsed, sorted(set(key_shape(body))), note, expect_error))
            return resp
        except ClientError as e:
            elapsed = int((time.monotonic() - started) * 1000)
            meta = e.response.get("ResponseMetadata", {})
            err = e.response.get("Error", {})
            self.calls.append(Call(self.service, op, meta.get("HTTPStatusCode"), err.get("Code"),
                                   (err.get("Message") or "")[:300], elapsed, [], note, expect_error))
            return None
        except (EndpointConnectionError, ReadTimeoutError) as e:
            elapsed = int((time.monotonic() - started) * 1000)
            self.calls.append(Call(self.service, op, None, type(e).__name__, str(e)[:300], elapsed, [], note, expect_error))
            return None

    def check(self, name: str, passed: bool | None, detail: str = "", silent: bool = False) -> None:
        self.checks.append(Check(self.service, name, passed, detail, silent=bool(silent) and passed is False))

    def check_sql(self, name: str, state: str | None, rows, expected, ok_state: str, reason: str = "") -> None:
        """SQL の確認。expected が ERROR なら「失敗すること」を期待する。

        失敗の出方を分けて記録する：
        - SQL がエラーになった → 気づける（silent=False）
        - SQL は成功したが結果が違う／エラーになるはずが成功した → 気づきにくい（silent=True）
        """
        if state is None:
            self.check(name, None, "SQL を投げられなかった")
            return
        succeeded = state == ok_state
        if expected is ERROR:
            self.check(name, not succeeded, f"成功して {rows} を返した" if succeeded else f"{state}", silent=succeeded)
        elif succeeded:
            self.check(name, rows == expected, str(rows), silent=rows != expected)
        else:
            self.check(name, False, f"{state}: {reason[:80]}".rstrip(": "))

    def wait_for(self, name: str, fn: Callable[[], tuple[bool, str]], timeout: int, interval: int = 3) -> tuple[bool, str]:
        """fn() が True を返すまで待つ。待ち時間の上限は接続先ごとに変える。"""
        deadline = time.monotonic() + timeout
        last = ""
        while time.monotonic() < deadline:
            ok, last = fn()
            if ok:
                return True, last
            time.sleep(interval)
        return False, f"timeout {timeout}s (last: {last})"

    def to_dict(self) -> dict:
        return {"calls": [asdict(c) for c in self.calls], "checks": [asdict(c) for c in self.checks]}


ERROR = object()  # check_sql の expected に渡す「エラーになるはず」の印


def run_scenario(service: str, body: Callable[[Recorder], None]) -> dict:
    """シナリオを実行する。途中で例外が出ても、defer した後片付けは必ず実行する。"""
    rec = Recorder(service)
    crashed = None
    try:
        body(rec)
    except Exception as e:  # noqa: BLE001
        import traceback
        crashed = f"{type(e).__name__}: {e}"[:300] + " | " + traceback.format_exc()[-600:]
    cleanup_errors = rec.run_cleanups()
    out = rec.to_dict()
    if crashed:
        out["crashed"] = crashed
    if cleanup_errors:
        out["cleanup_errors"] = cleanup_errors
    return out


def timeout_for(aws_seconds: int, emulator_seconds: int = 60) -> int:
    """本物は時間がかかる処理もあるので長めに、エミュレータは終わらない処理で止まらないよう短めに待つ。"""
    return aws_seconds if TARGET == "aws" else emulator_seconds


def iam_wait() -> None:
    """本物の IAM はロールを作ってから使えるまで数秒かかる。"""
    if TARGET == "aws":
        time.sleep(15)


def save(results: dict, out_dir: Path, name: str | None = None) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{name or TARGET}.json"
    path.write_text(json.dumps(results, ensure_ascii=False, indent=2, default=str) + "\n")
    return path
