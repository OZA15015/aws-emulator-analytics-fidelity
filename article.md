# AWS Emulator でデータ基盤のテストはどこまでできる？分析系7サービスを160項目で試してみた！

## はじめに

通信キャリアでデータ基盤の開発・運用をしている小澤です。2025-2026 Japan AWS Top Engineers (AI/ML Data Engineer)、2024-2026 Japan All AWS Certifications Engineers、2024 Japan AWS Jr. Champions に選出いただいており、BigData-JAWS の運営にも携わっています。

**本記事では、AWS の API を手元で動かせる AWS Emulator を EC2 に立て、分析系7サービスの160項目を、同じスクリプトでエミュレータと本物の AWS に流して比べてみました。取り込み（Kinesis・Firehose）はほぼ本物どおりでしたが、Athena と Redshift の SQL や一部の IAM は「エラーにならずに結果だけ違う」ところが残っていました。**

2026年11月11日に一般公開された AWS Emulator[^blog] は、発表の例が S3 や DynamoDB 中心で、分析系がどこまで本物どおりかはまだ情報がありません。そこで、次の2つを確かめてみました！

- **データ基盤のテストのうち、どこまでをエミュレータに任せられるか**
- **エミュレータでは通るのに、本物では結果が変わってしまうのはどこか**

コードと結果は GitHub に置いています。

- [OZA15015/aws-emulator-analytics-fidelity](https://github.com/OZA15015/aws-emulator-analytics-fidelity)

:::message
2026年11月29日に、同じ EC2 から同じスクリプトを、AWS Emulator（v1.0.815）と本物の AWS（東京リージョン）に流し、**本物の結果を正解**にして判定しています。
:::

## 1. AWS Emulator とは？

AWS Emulator は、手元に立てる「**AWS のふりをするサーバ**」です。起動すると `127.0.0.1:9297` で AWS の API を受け付け、本物と同じ形の返事を返します。データはメモリの中だけにあり、止めると消えます。

使い方は、普段 boto3 で AWS を動かすのと同じで、変わるのはリクエストの送り先だけです。今回の構成はこうなっています。

![検証の構成](/images/aws-emulator/arch.png)
*同じスクリプトを、接続先だけ変えてエミュレータと本物の AWS に流し、結果を並べる*

## 2. EC2 に立ててみた！

Amazon Linux 2023 の EC2 に、rpm で入れて起動します（macOS と Windows は Docker で動きます）。

```bash
sudo dnf install -y https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/latest/aws-emulator-x86_64.rpm
aws-emulator -v                      # Version: 1.0.815
aws-emulator --telemetry off &       # 127.0.0.1:9297 で起動
```

起動すると、`~/.aws/emulator/9297/` に設定ファイル、ダミーの認証情報、証明書ができます。設定ファイル（`config`）の中身はこれだけでした。

```ini
[default]
region = us-east-1
endpoint_url = https://127.0.0.1:9297
ca_bundle = /home/ec2-user/.aws/emulator/9297/ca.pem
s3 =
  signature_version = s3v4
```

送り先（`endpoint_url`）とエミュレータの証明書（`ca_bundle`）が入っているので、このファイルと認証情報のファイルを環境変数で指すだけで、AWS CLI や boto3 の送り先がエミュレータに切り替わります。今回のスクリプト（`scripts/env-emulator.sh`）では、念のため送り先と証明書も環境変数で指定しています。

```bash
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE   # 間違って本物に飛ばないように
export AWS_ENDPOINT_URL="https://127.0.0.1:9297"
export AWS_CONFIG_FILE="$HOME/.aws/emulator/9297/config"
export AWS_SHARED_CREDENTIALS_FILE="$HOME/.aws/emulator/9297/emulator_credentials"
export AWS_CA_BUNDLE="$HOME/.aws/emulator/9297/ca.pem"
export AWS_REGION=us-east-1
```

ポイントは、**コードの側は何も変えない**ことです。boto3 のクライアントはエンドポイントを指定せずに作るので、`AWS_ENDPOINT_URL` があればエミュレータに、なければ本物につながります。

```python
def client(service: str):
    # 再試行を 1 回にして、エラーやスロットリングが自動の再試行で隠れないようにする
    return boto3.client(service, config=Config(region_name=REGION, retries={"max_attempts": 1}))
```

全シナリオは、エミュレータで約5分、本物では約23分で流れました。

```bash
scripts/run-emulator.sh aws-emulator emulator "$(aws-emulator -v)"   # 起動 → 全シナリオ → 停止
source scripts/env-aws.sh && TARGET=aws python -m probe.run          # 本物（東京）に流す
python -m probe.compare                                              # 並べて results/map.md に
```

## 3. 検証方法

分析系のサービスは、API を呼ぶと「受け付けました」とすぐ返事をして、SQL の実行や S3 への書き込みは裏で後から行います。なので、成功の返事だけでは中身が動いたか分かりません。そこで、**データが届いたか、SQL の結果が正しいか**まで確かめました。

たとえば Athena は、SQL と「本物ならこうなるはず」の組を並べ、投げる → 終わるまで待つ → 結果を取る、をやって比べます。

```python
semantics = [
    ("0 で割るとエラーになる",           "SELECT 1 / 0",   ERROR),
    ("文字列と数値の足し算はエラーになる", "SELECT '1' + 1", ERROR),
    ("LIKE は大文字と小文字を区別する",   "SELECT count(*) FROM scores WHERE name LIKE 'ALICE'", [["0"]]),
]
```

一番大事にしたのは、期待と違ったときに**テストで気づけるかどうか**を分けて記録することです。

```python
# probe/core.py の check_sql を簡略化
if expected is ERROR:
    silent = state == "SUCCEEDED"      # エラーになるはずが成功した → 気づけない（⚠️）
elif state == "SUCCEEDED":
    silent = rows != expected          # 成功したが値が違う → 気づけない（⚠️）
else:
    silent = False                     # SQL がエラーになった → 気づける（❌）
```

| 記号 | 意味 |
|---|---|
| ✅ | 本物と同じ |
| ❌ | エラーや未実装になる。テストが落ちるので気づける |
| ⚠️ | エラーにならず違う結果が返る。**テストが通ってしまう** |

ほかにも、Kinesis はパーティションキーの MD5 から書き込み先のシャードを計算して返事と照らし、Firehose は S3 に届いたファイルの中身まで見ています。

## 4. 検証結果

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

呼んだ API は202個で、未実装（501）は0個でした。エミュレータの API の応答は中央値1ミリ秒です。

## 5. サービスごとの結果

### Kinesis・Firehose

Kinesis のシャードの決まり方やシャード分割は本物と同じで、Firehose は **17項目すべて**本物と同じでした。

意外だったのはスロットリングです。1シャードの上限（1,000件/秒）を超える速さで5,000件を書くと、エミュレータは0.1秒で3,964件をすぐに断りました。一方、本物は1.4秒で5,000件を**1件も断りませんでした。**

あれ・・・？と思い、本物で30秒書き続けてみました。

![本物の Kinesis が受け付けた件数](/images/aws-emulator/kinesis-burst.png)

本物は、最初の1秒で上限の約15倍（14,733件）を受け付け、そのあとはほぼ断り続けました。30秒の平均は約1,750件/秒です。**本物は短い突発を許し、エミュレータは許さない**、という違いでした。

### Athena・Redshift

Trino の関数は、試した11種類のうち9種類（`approx_distinct`、`TRY_CAST` など）がエラーになりました。エラーが `no such function` だったのでソースを確認すると、**Athena の SQL は SQLite で実行されていました。**

困るのは、エラーにならずに結果が違う SQL です。

| SQL | 本物の Athena | エミュレータ | なぜずれるか |
|---|---|---|---|
| `SELECT 1 / 0` | エラー | NULL | SQLite は0での割り算を NULL にする |
| `SELECT '1' + 1` | エラー | 2 | SQLite は文字列を数値に読み替える |
| `LIKE 'ALICE'`（データは alice） | 0件 | 1件 | SQLite の LIKE は大文字と小文字を区別しない |

不正なデータでクエリが落ちて気づく、という本物の動きが、エミュレータでは**静かに NULL や別の値になります。** Redshift Data API も SQLite で、`varchar(8)` に9文字入ってしまう、などの ⚠️ が4つありました。

### IAM

公式には「IAM ポリシーは AWS のようには評価されない」とあります[^guide]。そこで、権限ゼロのロールで各サービスを呼んでみました。

```python
none.client("s3").get_object(Bucket=bucket, Key="data.txt")   # エミュレータ：AccessDenied（本物と同じ）
none.client("athena").list_work_groups()                      # エミュレータ：成功してしまう（本物は AccessDenied）
```

S3、STS、Kinesis、Glue は本物どおり拒否されましたが、Firehose、Athena、S3 Tables、EMR Serverless、Redshift Data は通ってしまいました。「評価されない」のではなく、**サービスによって違う**というのが正確でした。

### バージョンによる違い（11/14 と 11/29）

最初に検証した11月14日の版（v1.0.382）と比べると、2週間で結果が40か所変わっていました。

| | v1.0.382（11/14） | v1.0.815（11/29） |
|---|---|---|
| 未実装（501）の API | 11個 | **0個** |
| Athena のパーティション、MSCK REPAIR TABLE | 全部読む、構文エラー | **本物どおり** |
| EMR Serverless の Spark ジョブ | 実行しない | **実行する** |

一方で、Glue の Spark の `df.filter` は、前の版ではエラーだったのが、**エラーにならずに0件を返す**ようになっていました。

## 6. 考察

### 差が出たのは SQL と IAM

⚠️ の14項目は、Athena・Redshift（SQL）と IAM に集中し、Kinesis と Firehose は0でした。

Kinesis や Firehose の動きは「ハッシュ範囲でシャードを決める」「バッファが溜まったら配信する」のように仕様で決まっていて、エミュレータもそのとおりに作れます。一方、Trino を丸ごと再現するのは現実的ではないので、SQLite で代用しています。SQLite は型の扱いが緩く、Trino は厳しいので、`CAST` のように1つずつ直しても、ほかの式で同じようなずれが出てくると考えます。実際に、2週間で `CAST` は直っていましたが、割り算や `LIKE` は残っていました。

一方で、API があるかどうかは2週間で埋まっていて（501 は0個）、差が残っているのは SQL の結果や権限のチェックの方でした。エミュレータを使うときは、「対応しているか」だけでなく、「中身を本物どおりに作っているか、別のもので代わりにしているか」を見ることが大事だと感じました。

### スロットリングについて

本物の Kinesis は、ドキュメントの1,000件/秒を少し超えただけではすぐには断らず、超える状態が続くと断るようでした。一方、エミュレータは1,000件/秒を超えた分をすぐに断るので、**本物なら通る短い突発でも失敗します。** 再送の処理を確かめたいときは、エミュレータの上限に頼らず、スタブで「この1件だけ失敗した」状態を作って確かめる方が確実です。

### エミュレータを使うときの注意点

実は、ドキュメントから立てた期待値は、本物で流したら4つ外れていました（Athena の `typeof(1.5)` が decimal ではなく double など）。そのうち2つは、エミュレータの方が本物と同じでした。ドキュメントを正解にすると、正しいエミュレータを「間違い」と判定してしまいます。

また、2週間で ❌ が ⚠️ に変わったものもありました。テストに使うなら、**バージョンを固定し、上げるときは今回のような確認を流し直す**必要があると思います。エミュレータに流すだけなら約5分なので、CI に組み込むこともできます。

## 7. データ基盤のテストでの使い分け

| テストしたいこと | おすすめ |
|---|---|
| Kinesis のキー設計、シャード分割、Firehose の配信設定 | **エミュレータ** |
| Glue Data Catalog、クローラ、Athena のパーティション | **エミュレータ** |
| Athena・Redshift を呼ぶ側のコード（投げる・待つ・取る） | **エミュレータ** |
| スロットリングと再送の処理 | スタブ |
| Athena・Redshift の SQL の中身 | 本物 |
| Athena や Firehose などへの IAM 権限 | 本物 |

## 8. まとめ

- **取り込みとカタログは任せられる**：Kinesis と Firehose はほぼ本物どおり
- **SQL の中身は任せられない**：SQLite で動くので、通って結果が違うものがある
- **IAM はサービスによって違う**：Athena などへの権限は本物で確かめる
- **スロットリングはエミュレータの方が厳しい**：本物は短い突発を受け付ける
- **2週間で大きく変わる**：バージョンを固定し、上げたら確認を流し直す

エミュレータを評価するときは、「動くか」だけでなく「**違うときにエラーになるか**」まで見ること、そして**正解は本物で確かめる**ことがおすすめです。

## 参考

[^blog]: [AWS エミュレータで AWS に対するアプリケーションのテストをローカルで実行する（AWS ブログ）](https://aws.amazon.com/jp/blogs/news/test-your-applications-against-aws-locally-with-aws-emulator/)
[^guide]: [AWS Emulator User Guide](https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html)

- [AWS Emulator を Linux で始める（User Guide）](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-linux.html)
- [aws/aws-emulator（GitHub）](https://github.com/aws/aws-emulator)
