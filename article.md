# AWS Emulator でデータ基盤のテストはどこまでできる？分析系7サービスを160項目で試してみた！

## はじめに

通信キャリアでデータ基盤の開発・運用をしている小澤です。2025-2026 Japan AWS Top Engineers (AI/ML Data Engineer)、2024-2026 Japan All AWS Certifications Engineers、2024 Japan AWS Jr. Champions に選出いただいており、BigData-JAWS の運営にも携わっています。

**本記事では、AWS の API を手元で動かせる AWS Emulator を EC2 に立て、Kinesis・Firehose・Glue・Athena など分析系7サービスの160項目を、同じスクリプトでエミュレータと本物の AWS に流して比べてみました。結論から言うと、取り込み（Kinesis・Firehose）はほぼ本物どおりでしたが、Athena と Redshift の SQL や一部の IAM は「エラーにならずに結果だけ違う」ところが残っていました。**

### この記事について

2026年11月11日に、AWS の API を手元で動かせる **AWS Emulator** が一般公開されました[^blog]。本物の AWS につながずにテストできるので、料金も待ち時間もかかりません。

ただ、テストに使うには「エミュレータで通ったら、本物でも同じように動く」ことが前提になります。発表で紹介されているのは S3 や DynamoDB が中心で、Kinesis や Glue、Athena のような分析系でこの前提が成り立つのかは、まだ情報がありません。

そこで本記事では、次の2つを確かめてみました！

- **データ基盤のテストのうち、どこまでをエミュレータに任せられるか**
- **エミュレータでは通るのに、本物では結果が変わってしまうのはどこか**（これが一番危ない）

検証に使ったコードは GitHub に置いています。

- [OZA15015/aws-emulator-analytics-fidelity](https://github.com/OZA15015/aws-emulator-analytics-fidelity)

:::message
2026年11月29日に、同じ EC2 から同じスクリプトを、AWS Emulator（v1.0.815）と本物の AWS（東京リージョン）に流しました。判定は**本物の結果を正解**にしています。エミュレータ側はリージョンを us-east-1 にして流したので、本物（東京）とはリージョンが違いますが、比べているのは動きと結果です。
:::

## 1. AWS Emulator とは？

AWS Emulator は、**手元に立てる「AWS のふりをするサーバ」**です。

使い方は、普段 boto3 で AWS を動かすのと全く同じです。違うのは、リクエストの送り先だけです。

```
いつも： boto3 ──インターネット──▶ 本物の AWS（kinesis.ap-northeast-1.amazonaws.com など）
今回：   boto3 ──マシンの中だけ──▶ aws-emulator（https://127.0.0.1:9297）
```

`aws-emulator` を起動すると、マシンの中に AWS の API を受け付けるサーバが立ち上がり、本物と同じ形の返事を返します。作ったストリームやテーブルはメモリの中にだけあり、止めると全部消えます。実装していない API は、HTTP 501（NotImplemented）を返します。

つまり、用意するのは「このサーバを起動しておくこと」と「接続先をこのサーバに向けること」の2つだけです。

## 2. EC2 に立ててみた！

今回は、手持ちの EC2（Amazon Linux 2023）に立てました。Linux は deb / rpm のパッケージ、macOS と Windows は Docker で動きます。

### インストールと起動

```bash
# インストール（x86_64 の場合。Graviton なら aarch64 の rpm）
sudo dnf install -y https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/latest/aws-emulator-x86_64.rpm

aws-emulator -v
# Version: 1.0.815

# 起動（127.0.0.1:9297 で HTTPS を受け付ける）
aws-emulator --telemetry off &
```

起動すると、`~/.aws/emulator/9297/` に、接続用の設定、ダミーの認証情報、証明書ができます。ヘルスチェックの URL で、起動し終わったかを確かめられます。

```bash
curl --cacert ~/.aws/emulator/9297/ca.pem https://127.0.0.1:9297/__admin/health
```

### 接続先をエミュレータに向ける

あとは、環境変数でこのファイルを指すだけです（`scripts/env-emulator.sh`）。

```bash
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE   # 本物の認証情報を外す
export AWS_ENDPOINT_URL="https://127.0.0.1:9297"                              # 呼び先をエミュレータに
export AWS_CONFIG_FILE="$HOME/.aws/emulator/9297/config"
export AWS_SHARED_CREDENTIALS_FILE="$HOME/.aws/emulator/9297/emulator_credentials"
export AWS_CA_BUNDLE="$HOME/.aws/emulator/9297/ca.pem"                         # エミュレータの証明書を信頼する
export AWS_REGION=us-east-1                                                   # 1 つのリージョンに固定する（下で説明）
```

本物の認証情報を最初に外しているのは、設定を間違えたときに、本物の AWS に飛んでしまわないようにするためです。

リージョンは、エミュレータはどれでも受け付けます。ただ、リージョンごとにリソースを分けないので、ユーザーガイドでは1つのリージョンに固定して使うように書かれています[^guide]。今回は us-east-1 にしました。なお、AWS がエミュレータの動きを本物と照らしているのはオレゴン（us-west-2）で、リージョンごとのサービスや機能の違いは反映されないとのことです。

ポイントは、**コードの側は何も変えない**ことです。boto3 のクライアントは、エンドポイントを指定せずに作っています。

```python
def client(service: str):
    return boto3.client(service, config=Config(
        region_name=REGION,
        retries={"max_attempts": 1, "mode": "standard"},  # 再試行で差が隠れないようにする
    ))
```

`AWS_ENDPOINT_URL` があればエミュレータに、なければ本物の AWS につながります。たとえば Kinesis に1件書くコードは、本物に書くときと1文字も変わりません。

```python
k = client("kinesis")
k.create_stream(StreamName=name, ShardCount=2)
r = k.put_record(StreamName=name, Data=b"session-0:0", PartitionKey="session-0")
print(r["ShardId"])   # エミュレータが決めたシャードが返ってくる
```

再試行を1回にしているのは、boto3 の自動の再試行で、エラーやスロットリングが見えなくなるのを防ぐためです。

### 全シナリオを流す

実際には、起動から片付けまでを1本のスクリプトにしています（`scripts/run-emulator.sh` の抜粋）。

```bash
aws-emulator --telemetry off > /tmp/emulator.log 2>&1 &   # 裏で起動
EMU_PID=$!
trap 'kill $EMU_PID' EXIT                                  # 途中で失敗しても必ず止める

for _ in $(seq 30); do                                     # 起動し終わるまで待つ
  curl -sf --cacert ~/.aws/emulator/9297/ca.pem https://127.0.0.1:9297/__admin/health && break
  sleep 1
done

source scripts/env-emulator.sh                             # 接続先をエミュレータに
TARGET=emulator python3 -m probe.run                       # 全シナリオを流す → results/emulator.json
```

本物に流すときは、エミュレータ用の変数を外して東京リージョンを向けるだけです。

```bash
source scripts/env-aws.sh            # AWS_ENDPOINT_URL などを外し、AWS_REGION=ap-northeast-1 に
TARGET=aws python -m probe.run       # → results/aws.json
python -m probe.compare              # 2つを並べて results/map.md を作る
```

全シナリオは、エミュレータで約5分、本物では約23分で流れました。本物は、ストリームやワークグループが使えるようになるまでの待ちや、Firehose のバッファ待ちがあるためです。

## 3. どうやって確かめたか

### 「受け付けた」だけでは分からない

分析系のサービスは、API を呼ぶと「受け付けました」とすぐに返事をして、実際の処理（SQL の実行や S3 への書き込み）は裏で後から行うものが多いです。そのため、成功の返事が来ても、中身が本当に動いたとは限りません。極端に言えば、ID を返すだけで何もしない実装でも 200 は返せます。

そこで、API の応答だけでなく、**データが届いたか、SQL の結果が正しいか**まで確かめました。サービスごとのシナリオ（`probe/scenarios/*.py`）は、どれも「API を呼ぶ → 結果を確かめる」の並びになっています。

### API を呼んで記録する

API の呼び出しは、すべて次の `call()` を通しています（簡略化）。成功しても失敗しても例外を投げず、ステータス、エラーコード、応答のキーの一覧、かかった時間を記録します。

```python
def call(self, svc_client, op, note=None, expect_error=False, **params):
    try:
        resp = getattr(svc_client, op)(**params)
        self.calls.append(Call(op, resp["ResponseMetadata"]["HTTPStatusCode"], None,
                               shape=key_shape(resp), ...))   # 応答のキーの一覧も残す
        return resp
    except ClientError as e:
        self.calls.append(Call(op, e.response["ResponseMetadata"]["HTTPStatusCode"],
                               e.response["Error"]["Code"], ...))
        return None
```

応答のキーの一覧まで残しているのは、本物と並べたときに「同じ API なのに返ってくる項目が違う」も見つけるためです。

### SQL の結果を確かめる（Athena）

Athena は、SQL と「本物ならこうなるはず」の組を並べています。

```python
semantics = [
    ("0 で割るとエラーになる",           "SELECT 1 / 0",                                       ERROR),
    ("文字列と数値の足し算はエラーになる", "SELECT '1' + 1",                                    ERROR),
    ("LIKE は大文字と小文字を区別する",   "SELECT count(*) FROM scores WHERE name LIKE 'ALICE'", [["0"]]),
]
```

1つずつ、投げる → 終わるまで待つ → 結果を取る、をやって期待値と比べます。Athena は投げた時点では ID しか返さないので、`get_query_execution` で終わるのを待ってから結果を取ります。

```python
qid = ath.start_query_execution(QueryString=sql, WorkGroup=wg,
                                QueryExecutionContext={"Database": db})["QueryExecutionId"]
state = wait_until_done(qid)   # SUCCEEDED / FAILED / CANCELLED になるまで 1 秒ごとに見る（簡略化）
if state == "SUCCEEDED":
    rows = ath.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
```

### 期待と違ったときに「気づけるか」を分ける

この検証で一番大事にしたのが、ここです。期待と違ったときでも、**エラーになって気づけるもの**と、**成功として返ってきて気づけないもの**では、テストへの影響が全く違います。

```python
# probe/core.py の check_sql を簡略化
if expected is ERROR:                  # エラーになるはずの SQL
    passed = state != "SUCCEEDED"
    silent = state == "SUCCEEDED"      # 成功してしまった → 気づけない（⚠️）
elif state == "SUCCEEDED":
    passed = rows == expected
    silent = rows != expected          # 成功したが値が違う → 気づけない（⚠️）
else:
    passed, silent = False, False      # SQL がエラーになった → 気づける（❌）
```

| 記号 | 意味 | テストへの影響 |
|---|---|---|
| ✅ | 本物と同じ | エミュレータに任せてよい |
| ❌ | エラーや未実装（501）になった | テストが落ちるので気づける |
| ⚠️ | エラーにならず、違う結果が「成功」で返った | **テストが通ってしまう** |

❌ は「ここは使えない」とわかるだけで害はありません。**危ないのは ⚠️ です。** エミュレータで通ったテストが、本物では違う結果になります。

### Kinesis のシャードを計算で確かめる

Kinesis は、パーティションキーの MD5 を128ビットの整数にして、その値がハッシュ範囲に入るシャードに書き込みます。これを手元で計算して、`PutRecord` が返した `ShardId` と同じかを確かめています。

```python
def shard_for(partition_key: str, shards: list[dict]) -> str:
    h = int(hashlib.md5(partition_key.encode()).hexdigest(), 16)
    for s in shards:
        r = s["HashKeyRange"]
        if int(r["StartingHashKey"]) <= h <= int(r["EndingHashKey"]):
            return s["ShardId"]
```

シャードを2本から4本に分割したあとも、同じ計算で新しい子シャードに入るか、閉じた親シャードを読み切ると `ChildShards` で子が返るか（KCL などが子に進む合図）まで見ています。

### Firehose は S3 に届いたかを見る

Firehose は、送ったデータがバッファの時間（60秒）を過ぎてから S3 に書かれます。なので、送ったあとに S3 を見に行き、届いたファイルの中身まで確かめています（簡略化）。

```python
fh.put_record_batch(DeliveryStreamName=name, Records=records)   # 11 件送る
# 60 秒のバッファが切れるまで、5 秒ごとに S3 を見る
keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix="direct/").get("Contents", [])]
body = b"".join(s3.get_object(Bucket=bucket, Key=k)["Body"].read() for k in keys)
assert body.decode().count("\n") == 11
```

### 正解は本物にする

期待値は、まず公式ドキュメントから立てました。ただ、本物で流したら**こちらの期待値の方が4つ外れていました**（後で紹介します）。そこで最終的な判定は、本物の結果を正解にしています。期待値が外れた項目は、理由と一緒にコードに残しています。

```python
REAL_CORRECTIONS = {
    "書き込み上限（1,000 レコード/秒）を超えるとスロットリングされる": (
        LOUD, "本物は 1 秒前後の突発なら上限を超えても受け付けた。エミュレータは超えた分をすぐ断る"),
    "BatchGetPartition が、ある 2 件を返し、ない 1 件を UnprocessedKeys に入れる": (
        PASS, "本物も、ない 1 件は UnprocessedKeys に入れず返さないだけ（エミュレータと同じ）"),
}
```

流し終わると、こんな表が項目ごとにできます（Athena の一部）。

```
| 確認 | 判定 | エミュレータの値 | 本物の値 |
|---|---|---|---|
| 意味：0 で割るとエラーになる | ⚠️ | 成功して [[None]] を返した | FAILED |
| 意味：文字列と数値の足し算はエラーになる | ⚠️ | 成功して [['2']] を返した | FAILED |
| 意味：LIKE は大文字と小文字を区別する | ⚠️ | [['1']] | [['0']] |
```

## 4. 結果

| サービス | 確認 | ✅ | ❌ | ⚠️ |
|---|---|---|---|---|
| Kinesis Data Streams | 18 | 17 | 1 | 0 |
| Data Firehose | 17 | **17** | 0 | 0 |
| Glue | 35 | 33 | 1 | 1 |
| Athena | 37 | 23 | 10 | **4** |
| S3 Tables | 8 | 7 | 1 | 0 |
| EMR Serverless | 4 | **4** | 0 | 0 |
| Redshift Data API | 18 | 12 | 2 | **4** |
| IAM の評価 | 15 | 10 | 0 | **5** |
| 通し（Kinesis → Athena） | 8 | **8** | 0 | 0 |
| **合計** | 160 | 131 | 15 | 14 |

呼んだ API は202個で、未実装（501）は0個でした。応答のキーまで本物と同じだったのは153個で、45個は DPUSeconds や DbUser のような一部のキーが足りないか余分でした。エミュレータの API の応答は中央値1ミリ秒です。全項目は GitHub の `results/map.md` にあります。

Kinesis → Firehose → S3 → Glue のクローラ → Athena と、取り込みから集計までを通したシナリオも、8項目すべて本物と同じ結果になりました。

## 5. 見どころ

### ① 取り込みはかなり本物、ただしスロットリングは別物

Kinesis は、パーティションキーの MD5 で決まるシャードに入るか、シャード分割のあとに `ChildShards` で子が返るかまで、**本物と同じ**でした。Firehose は **17項目すべて期待どおり**で、動的パーティショニングや Parquet への変換も実際に処理され、60秒のバッファもちゃんと待たされます。

意外だったのはスロットリングです。1シャードの上限（1,000件/秒）を超える速さで5,000件を書くと、エミュレータは0.1秒で3,964件をすぐに断りました。一方、本物は1.4秒で5,000件を**1件も断りませんでした。**

あれ・・・？と思い、本物で上限を超える速さのまま30秒書き続けてみました（`scripts/kinesis_burst.py`）。

```
 秒 | 受け付け | 断られた
  0 |   14,733 |   63,767
  1 |        0 |   96,500
  2 |        0 |   97,000
  ...
 15 |   13,392 |   82,608
 ...
 29 |   11,818 |   85,182
```

本物は、最初の1秒で上限の約15倍（14,733件）を受け付け、そのあとはほぼ断り続けました。ときどきまとめて受け付ける秒があり、30秒の平均は約1,750件/秒です。上限を超え続ければ本物も断るので、スロットリング自体は本物でも起きます。違うのは**短い突発の扱いで、エミュレータの方が本物より厳しい**ことです。

### ② Athena の中身は SQLite

Trino の関数や構文は、試した11種類のうち9種類（`approx_distinct`、`TRY_CAST`、`max_by` など）がエラーになりました。エラーメッセージが `no such function` だったのでソースを確認すると、**Athena の SQL は SQLite で実行されていました。**

本物の Athena は Trino ベースのエンジンで動いていますが、エミュレータの Athena は SQLite で SQL を実行しています。そのため、Trino と SQLite で振る舞いが違う SQL は、結果もずれます。

エラーになるだけなら気づけます。困るのは、次のように**通って結果が違う** SQL です。

| SQL | 本物の Athena | エミュレータ | なぜずれるか |
|---|---|---|---|
| `SELECT 1 / 0` | エラー | 成功して NULL | SQLite は0での割り算をエラーにせず、NULL を返す |
| `SELECT '1' + 1` | エラー | 成功して 2 | SQLite は文字列を数値に読み替えて足し算する |
| `LIKE 'ALICE'`（データは alice） | 0件 | 1件 | SQLite の LIKE は、英字の大文字と小文字を区別しない |
| `typeof(1.5)` | double | real | SQLite の小数の型名が real |

「本物の Athena」の列は、実際に本物に流した結果です。

`/` や `LIKE` はどのクエリにも出てきます。不正なデータでクエリが落ちて気づく、という本物の動きが、エミュレータでは**静かに NULL や別の値になります。** Redshift Data API も同じく SQLite で、`CAST('abc' AS integer)` が0になる、`varchar(8)` に9文字入ってしまう、などの ⚠️ が4つありました。

### ③ IAM は一部のサービスでだけ評価される

公式には「IAM ポリシーは AWS のようには評価されない」とあります[^guide]。一方、権限のないロールを渡した Firehose は配信せず、Glue のジョブは失敗しました。

そこで、権限を1つも付けないロールを引き受けて、そのロールで各サービスを呼んでみました。

```python
c = sts.assume_role(RoleArn=none_arn, RoleSessionName="probe")["Credentials"]   # 権限ゼロのロール
none = boto3.Session(aws_access_key_id=c["AccessKeyId"], aws_secret_access_key=c["SecretAccessKey"],
                     aws_session_token=c["SessionToken"])

none.client("s3").get_object(Bucket=bucket, Key="data.txt")   # エミュレータ：AccessDenied（本物と同じ）
none.client("athena").list_work_groups()                      # エミュレータ：成功してしまう（本物は AccessDenied）
```

| 呼び出し先 | 本物 | エミュレータ |
|---|---|---|
| S3（ID ベース、バケットポリシーの Deny）、STS（信頼ポリシー）、Kinesis、Glue | 拒否 | ✅ ちゃんと拒否される |
| Firehose、Athena、S3 Tables、EMR Serverless、Redshift Data | 拒否 | ⚠️ 全部通る |

**「評価されない」のではなく、「サービスによって評価されたり、されなかったりする」**が正確でした。Firehose が失敗したのは、渡したロールで S3 を呼び、その S3 が拒否したためと考えられます。サービスロールの S3 権限はテストできますが、`athena:StartQueryExecution` のような権限は、今の版では確かめられません。

### ④ 本物に流したら、こちらの期待値が4つ外れた

ドキュメントから立てた期待値のうち、本物で外れたのは次の4つでした。

| 確認 | ドキュメントから立てた期待値 | 本物 |
|---|---|---|
| Athena の `typeof(1.5)` | decimal | double |
| Kinesis の書き込み上限を超える | すぐ断られる | 短い突発は受け付ける |
| Kinesis の読み出し上限を超える | すぐ断られる | 1秒以内の20回は通る |
| Glue の BatchGetPartition で、ないパーティションを指定する | UnprocessedKeys に入る | 入らず、返さないだけ |

エミュレータだけで流していたら、Kinesis の読み出しと Glue の2つは「エミュレータが本物と違う」と誤って書くところでした・・・。

### ⑤ 2週間で結果が40か所変わった

実は、最初にこの検証をしたのは11月14日の版（v1.0.382）でした。今回、本物と比べるために流し直したところ、2週間で結果が40か所変わっていました（確認29か所、API 11個）。

| | v1.0.382（11/14） | v1.0.815（11/29） |
|---|---|---|
| 未実装（501）の API | 11個 | **0個** |
| Athena のパーティション（登録した分だけ読む、MSCK REPAIR TABLE） | 全部読む、構文エラー | **本物どおり** |
| Athena の `CAST('abc' AS integer)` | 成功して 0 | **エラー（本物どおり）** |
| EMR Serverless の Spark ジョブ | 記録するだけで実行しない | **実行して S3 に書く** |
| Glue の Spark の DataFrame 操作 | ほぼ AttributeError | ほぼ動く |

11月14日の版でいちばん危なかった「パーティションの登録漏れが再現されない」は、今の版では直っています。

逆に、Glue の Spark で `df.filter` が、本物では3件返るところを**エラーにならずに0件を返す**ようになりました。前の版ではエラーで気づけたものが、静かな差に変わっています。

## 6. 考察

### 「対応している」と「同じ意味で動く」は別物

今回の結果を、エミュレータの作り込みの深さで3つの層に分けると、傾向がはっきりしました。

| 層 | 見たもの | 結果 |
|---|---|---|
| API の形 | 呼べるか、応答のキーが同じか | 202個すべて呼べた（501 は0）。キーまで同じなのは153個 |
| 動作の意味 | SQL の結果、データの届き方、シャードの決まり方 | 取り込みは本物どおり。SQL で ⚠️ が8つ |
| 認可 | 権限のないロールが拒否されるか | 拒否されるのは一部のサービスだけ。⚠️ が5つ |

2週間で未実装が0になったように、**API の形はすぐに埋まっていきます。** 一方、⚠️ が残っているのは、動作の意味と認可の層です。「このサービスに対応しているか」だけを見てエミュレータを選ぶと、ここを見落とすと感じました。

### ⚠️ は「別の実装で代用している」ところに出る

⚠️ の14項目は、Athena（4）、Redshift Data API（4）、IAM（5）、Glue の Spark（1）に集中していて、Kinesis と Firehose は0でした。

Kinesis や Firehose の動きは、ハッシュキーの範囲でシャードを決める、バッファが溜まったら配信する、のように仕様で決まっていて、エミュレータもその仕様どおりに作れます。一方、Athena の SQL エンジン（Trino）を丸ごと再現するのは現実的ではないので、エミュレータは SQLite に置き換えています。

SQLite は、値の型を緩く扱うデータベースです。文字列の `'1'` は必要なら数値として扱い、0での割り算は NULL にします。Trino は型に厳しく、同じ SQL をエラーにします。`CAST` のように、関数ごとに個別に直すことはできますが（実際に2週間で直っていました）、**型の扱いそのものの違いは、別の式で何度でも顔を出す**と考えます。SQL の中身を確かめたいなら、エミュレータではなく、本物の Athena か、同じ Trino 系のエンジンで流す方が確実です。

### スロットリングは「上限の数字」と「本物の動き」が違う

エミュレータは、ドキュメントの上限（1シャード1,000件/秒）を、そのまま1秒ごとの厳密な上限として作っているようです。本物は、最初の1秒で14,733件を受け付けたように、短い突発は許したうえで、超え続けると断ります。ドキュメントの数字は「この量までは保証する」という意味で、「これを超えたらすぐ断る」という意味ではないと考えます。

テストで困るのは、**本物なら通る短い突発でも、エミュレータでは失敗する**ことです。逆に、エミュレータでスロットリングが起きる量を基準に設計すると、本物で断られ始める量とはずれます。再送の処理が正しいかは、エミュレータの上限に頼らず、リポジトリの `examples/` のようにスタブで「この1件だけ断られた」を作って確かめる方が確実だと感じました。

### 版を上げると、気づける差が静かな差に変わることがある

2週間で40か所変わった中には、Glue の `df.filter` のように、エラー（❌）だったものが静かな差（⚠️）に変わったものがありました。機能が増えると、それまで「使えない」と分かっていた場所が、「動くけど結果が違う」場所に変わることがあります。

なので、エミュレータをテストに使うなら、**バージョンを固定し、上げるときは今回のような確認を流し直す**のが前提になると考えます。今回のスクリプトは、エミュレータに流すだけなら約5分で終わるので、版を上げるたびに CI で流す、という使い方もできます。

### エミュレータを評価するときも、正解は本物で確かめる

期待値が外れた4項目のうち、Kinesis の読み出しと Glue の BatchGetPartition は、ドキュメントから立てた私の期待値は外れ、**エミュレータは本物と同じ**動きをしていました。AWS Emulator は、ドキュメントに書かれていない細かい動きまで、本物に寄せて作られている部分があるようです。

逆に言うと、エミュレータを評価する側も、ドキュメントを正解にすると、正しいエミュレータを「間違っている」と判定してしまいます。今回、本物で流すのに約23分かかりましたが、**正解を本物で一度取っておく**ことの価値は大きいと感じました。

## 7. データ基盤のテストでの使い分け

ここまでの結果から、データ基盤のテストでの使い分けをまとめました。

| テストしたいこと | おすすめ |
|---|---|
| Kinesis のキー設計、順序、シャード分割をまたぐコンシューマ | **エミュレータ** |
| Kinesis のスロットリングと再送の処理 | スタブ（エミュレータの方が厳しい） |
| Firehose の配信設定（プレフィックス、動的パーティショニング、形式変換） | **エミュレータ** |
| Glue Data Catalog、クローラ | **エミュレータ** |
| Athena のパーティションの登録と読み取り | **エミュレータ**（v1.0.815 から） |
| Athena・Redshift を呼ぶ側のコード（投げる・待つ・取る） | **エミュレータ** |
| Athena・Redshift の SQL の中身（割り算、型、LIKE、方言） | 本物 |
| EMR Serverless の簡単な Spark ジョブの起動と完了 | **エミュレータ**（v1.0.815 から） |
| S3 Tables を Iceberg のクライアントから読み書き | 本物 |
| Athena や Firehose などへの IAM 権限 | 本物 |

リポジトリの `examples/` には、セッションごとの順序を守って Kinesis に書くプロデューサと、そのテストを置いています。シャード分割の動きはエミュレータで、「この1件だけスロットリング」はスタブで確かめていて、3本で約3秒です。

## 8. まとめ & 今後の意気込み

AWS Emulator を分析系7サービスで試し、本物と比べてわかったことは、次の5つです。

- **取り込みとカタログは任せられる**：Kinesis と Firehose はかなり本物に近い
- **SQL の中身は任せられない**：SQLite で動くので、通って結果が違うものがある
- **IAM は一部のサービスだけ**：Athena や Firehose などへの権限は本物で確かめる
- **スロットリングはエミュレータの方が厳しい**：本物は短い突発を受け付ける
- **2週間で大きく変わる**：未実装は11個から0個に。バージョンを固定して使う

エミュレータを評価するときは、「動くか」だけでなく**「違うときにエラーになるか」**まで見ること、そして**正解は本物で確かめる**ことがおすすめです。

> 📌 ここに業務からの一言を入れる

今後の目標です。

- バージョンが上がるたびに流し直し、表を更新していく
- 本物の Kinesis のスロットリングが、どんな条件で断り始めるのかを詳しく調べる
- 見つけた差を AWS Emulator の Issues に報告する

頑張っていきたいと思います！

## 参考

[^blog]: [AWS エミュレータで AWS に対するアプリケーションのテストをローカルで実行する（AWS ブログ）](https://aws.amazon.com/jp/blogs/news/test-your-applications-against-aws-locally-with-aws-emulator/)（11月11日に一般公開、未実装の操作は HTTP 501）
[^guide]: [AWS Emulator User Guide](https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html)（"doesn't evaluate IAM policies and resource-based policies the way AWS does"）

- [AWS Emulator を Linux で始める（AWS Emulator User Guide）](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-linux.html)
- [aws/aws-emulator（GitHub）](https://github.com/aws/aws-emulator)（CC0-1.0。PR は受け付けず、差は Issues に報告する）
