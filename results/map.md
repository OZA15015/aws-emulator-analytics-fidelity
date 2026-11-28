# 対応マップ

- エミュレータ: Version: 1.0.815（2026-11-28T19:23:49+00:00 に実行、boto3 1.44.13）
- 本物の AWS: 比較あり（2026-11-28T18:32:21+00:00 に実行）
- 判定: 本物の AWS の結果を正解にして、エミュレータが同じ動きをしたか
- 記号: ✅ 期待どおり / ❌ 期待と違う（エラーや未実装で気づける） / ⚠️ 期待と違う（成功として返るので気づきにくい） / — 確かめられなかった

## サマリ

| サービス | 呼んだ API | 未実装（501） | 確認 | ✅ | ❌ | ⚠️ | — |
|---|---|---|---|---|---|---|---|
| Kinesis Data Streams | 26 | 0 | 18 | 17 | 1 | 0 | 0 |
| Data Firehose | 17 | 0 | 17 | 17 | 0 | 0 | 0 |
| Glue | 41 | 0 | 35 | 33 | 1 | 1 | 0 |
| Athena | 40 | 0 | 37 | 23 | 10 | 4 | 0 |
| S3 Tables | 26 | 0 | 8 | 7 | 1 | 0 | 0 |
| EMR Serverless | 14 | 0 | 4 | 4 | 0 | 0 | 0 |
| Redshift Data API | 27 | 0 | 18 | 12 | 2 | 4 | 0 |
| IAM の評価（権限のないロールで呼ぶ） | 2 | 0 | 15 | 10 | 0 | 5 | 0 |
| 通し（Kinesis → Firehose → S3 → Glue → Athena） | 9 | 0 | 8 | 8 | 0 | 0 | 0 |
| **合計** | 202 | 0 | 160 | 131 | 15 | 14 | 0 |

## バージョン間の変化（v1.0.382 (a978cc2, 2026-11-14) → Version: 1.0.815）

| サービス | 確認 / API | 旧 | 新 |
|---|---|---|---|
| Glue | Spark：df.filter | ❌ AttributeError: 'DataFrame' object has no attribut | ⚠️ 0 |
| Glue | Spark：df.withColumn | ❌ AttributeError: 'DataFrame' object has no attribut | ✅ 5 |
| Glue | Spark：df.groupBy().count() | ❌ AttributeError: 'DataFrame' object has no attribut | ✅ 5 |
| Glue | Spark：df.join | ❌ AttributeError: 'DataFrame' object has no attribut | ✅ 5 |
| Glue | Spark：df.orderBy | ❌ AttributeError: 'DataFrame' object has no attribut | ✅ dave |
| Glue | Spark：df.distinct | ❌ AttributeError: 'DataFrame' object has no attribut | ✅ 5 |
| Glue | Spark：pyspark.sql.functions | ❌ ImportError: cannot import name 'functions' from ' | ✅ 95 |
| Glue | Spark：df.write.parquet | ❌ AttributeError: 'DataFrameWriter' object has no at | ✅ written（1 個） |
| Glue | Spark：write_dynamic_frame（Parquet） | ❌ UnwritableFormat: this emulator writes a frame as  | ✅ written（1 個） |
| Athena | 基本：名前のない列が _col0（型は integer）になる | ⚠️ 1 + 1 / integer | ✅ _col0 / integer |
| Athena | 形式：Parquet のテーブルを読める | ❌ FAILED: the data of probe_a14eccf2.pq is stored as | ✅ [['a', '2'], ['b', '1']] |
| Athena | パーティション：カタログに登録した 1 日分だけを読む（2 件） | ⚠️ [['3']] | ✅ [['2']] |
| Athena | パーティション：パーティション列（dt）で集計できる | ❌ FAILED: COLUMN_NOT_FOUND: line 1:8: Column 'dt' ca | ✅ [['2026-11-01', '2']] |
| Athena | パーティション：MSCK REPAIR TABLE が通る | ❌ FAILED: near "MSCK": syntax error in MSCK REPAIR T | ✅ SUCCEEDED |
| Athena | パーティション：MSCK REPAIR TABLE のあと 2 日分（3 件）になる | — MSCK REPAIR TABLE が失敗したので確かめられない | ✅ [['3']] |
| Athena | 方言：CROSS JOIN UNNEST | ❌ FAILED: near "[1, 2, 3]": syntax error in SELECT s | ✅ [['6']] |
| Athena | 方言："$path" 疑似列 | ❌ FAILED: COLUMN_NOT_FOUND: line 1:23: Column '$path | ✅ [['1']] |
| Athena | 意味：数値にできない文字列の CAST はエラーになる | ⚠️ 成功して [['0']] を返した | ✅ FAILED |
| Athena | 意味：真偽値は true / false で返る | ⚠️ [['1']] | ✅ [['true']] |
| Athena | 書き込み：CTAS で作ったテーブルを読める | ❌ FAILED: TABLE_NOT_FOUND: line 1:15: Table 'awsdata | ✅ [['3'], ['2']] |
| Athena | 書き込み：CTAS が S3 にファイルを書く | ❌ 0 個 | ✅ 1 個 |
| Athena | API: ListDataCatalogs  | 未実装（501） | 200 |
| Athena | API: ListEngineVersions  | 未実装（501） | 200 |
| Athena | API: ListDatabases  | 未実装（501） | 200 |
| Athena | API: GetDatabase  | 未実装（501） | 200 |
| Athena | API: ListNamedQueries  | 未実装（501） | 200 |
| S3 Tables | Iceberg REST: GET /v1/config に答える | ❌ HTTP 501 | ✅ HTTP 200 |
| S3 Tables | Iceberg REST: 名前空間の一覧に答える | ❌ HTTP 501 | ✅ HTTP 200 |
| S3 Tables | API: GetTableEncryption  | 未実装（501） | 200 |
| S3 Tables | API: PutTableBucketPolicy  | 未実装（501） | 200 |
| S3 Tables | API: GetTableBucketPolicy  | 未実装（501） | 200 |
| S3 Tables | API: DeleteTableBucketPolicy  | 未実装（501） | 204 |
| EMR Serverless | Spark ジョブが SUCCESS になる | ❌ FAILED This emulator records job runs but executes | ✅ SUCCESS |
| EMR Serverless | ジョブのスクリプトが S3 に結果を書く | ❌ 0 個 | ✅ 2 個 |
| Redshift Data API | API: ListSchemas  | 未実装（501） | 200 |
| Redshift Data API | API: ListTables  | 未実装（501） | 200 |
| IAM の評価（権限のないロールで呼ぶ） | 権限なし → Kinesis：ListStreams が拒否される | ⚠️ 成功した | ✅ AccessDeniedException |
| IAM の評価（権限のないロールで呼ぶ） | 権限なし → Kinesis：CreateStream が拒否される | ⚠️ 成功した | ✅ AccessDeniedException |
| IAM の評価（権限のないロールで呼ぶ） | 権限なし → Glue：GetDatabases が拒否される | ⚠️ 成功した | ✅ AccessDeniedException |
| 通し（Kinesis → Firehose → S3 → Glue → Athena） | クエリ：Parquet の経路を Athena で数えると 30 件 | ❌ FAILED: the data of probe_pipe_f7ce08d0.events_par | ✅ [['30']] |

## サービスごとの結果

### Kinesis Data Streams

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| DescribeStreamSummary | 存在しないストリーム | 動く | どちらも 400 ResourceNotFoundException |
| CreateStream |  | 動く |  |
| DescribeStreamSummary |  | 動く |  |
| DescribeStream |  | 動く |  |
| ListShards |  | 動く |  |
| PutRecord |  | 動く |  |
| PutRecords |  | 動く |  |
| GetShardIterator |  | 動く |  |
| GetRecords |  | 動くが応答の形が違う | 余分: Records[].EncryptionType |
| PutRecord | ExplicitHashKey | 動く |  |
| GetShardIterator | LATEST | 動く |  |
| GetShardIterator | AT_TIMESTAMP | 動く |  |
| UpdateShardCount |  | 動く |  |
| ListShards | 分割後 | 動く |  |
| IncreaseStreamRetentionPeriod |  | 動く |  |
| AddTagsToStream |  | 動く |  |
| ListTagsForStream |  | 動く |  |
| StartStreamEncryption |  | 動く |  |
| RegisterStreamConsumer |  | 動く |  |
| DescribeStreamConsumer |  | 動く |  |
| SubscribeToShard |  | 動く |  |
| DeregisterStreamConsumer |  | 動く |  |
| CreateStream | オンデマンド | 動く |  |
| CreateStream | 1 シャード（上限の確認用） | 動く |  |
| PutRecord | 1 MiB を超えるレコード | 動く | どちらも 400 ValidationException |
| DeleteStream |  | 動く |  |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| CreateStream のあと ACTIVE になる | ✅ | ACTIVE | ACTIVE |  |
| PutRecords の FailedRecordCount が 0 | ✅ | 0 | 0 |  |
| 書いたレコードが全部読める | ✅ | 100/100 | 100/100 |  |
| パーティションキーの MD5 で決まるシャードに入る | ✅ | ずれたキー 0 種類 | ずれたキー 0 種類 |  |
| 同じキーのレコードが書いた順に読める | ✅ |  |  |  |
| ExplicitHashKey で指定したシャードに入る | ✅ | shardId-000000000001（期待 shardId-000000000001） | shardId-000000000001（期待 shardId-000000000001） |  |
| AT_TIMESTAMP（1 時間前）から読むと全件返る | ✅ | 55 件 | 55 件 |  |
| UpdateShardCount のあと ACTIVE に戻る | ✅ | ACTIVE | ACTIVE |  |
| 分割後に開いているシャードが 4 本 | ✅ | 4 本 / 全 6 本 | 4 本 / 全 6 本 |  |
| 子シャードに ParentShardId が付く | ✅ | 4 本 | 4 本 |  |
| 開いているシャードのハッシュ範囲が 0〜2^128-1 をすき間なく覆う | ✅ | 4 範囲 | 4 範囲 |  |
| 閉じた親シャードを読み切ると NextShardIterator が無くなる | ✅ |  |  |  |
| 読み切ったときに ChildShards が返る | ✅ | shardId-000000000002,shardId-000000000003 | shardId-000000000002,shardId-000000000003 |  |
| 分割後の書き込みが、新しい範囲で決まる子シャードに入る | ✅ | shardId-000000000002（ACTIVE から 0 秒後） | shardId-000000000002（ACTIVE から 0 秒後） |  |
| SubscribeToShard でイベントが届く | ✅ | SubscribeToShardEvent | SubscribeToShardEvent |  |
| オンデマンドのストリームが 4 シャードで始まる | ✅ | 4 本 | 4 本 |  |
| 書き込み上限（1,000 レコード/秒）を超えるとスロットリングされる | ❌ | 0.1 秒で 5,000 件（82,626 件/秒）、失敗 3964 件 ProvisionedThroughputExceededException | 1.4 秒で 5,000 件（3,455 件/秒）、失敗 0 件 | 本物は 1 秒前後の突発なら上限を超えても受け付けた。エミュレータは超えた分をすぐ断る（エミュレータの方が厳しい） |
| 読み出し上限（GetRecords 5 回/秒）を超えるとスロットリングされる | ✅ | 0.02 秒で 20 回、スロットリング 0 回 | 0.81 秒で 20 回、スロットリング 0 回 | 本物も 1 秒以内の 20 回ではスロットリングしなかった（エミュレータと同じ） |

### Data Firehose

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| DescribeDeliveryStream | 存在しない配信ストリーム | 動く | どちらも 400 ResourceNotFoundException |
| CreateDeliveryStream | direct | 動く |  |
| CreateDeliveryStream | gzip | 動く |  |
| CreateDeliveryStream | dynamic | 動く |  |
| CreateDeliveryStream | parquet | 動く |  |
| CreateDeliveryStream | fromks | 動く |  |
| CreateDeliveryStream | noperm | 動く |  |
| PutRecord |  | 動く |  |
| PutRecordBatch |  | 動く |  |
| PutRecord | Kinesis ソースに直接 PUT | 動く | どちらも 400 InvalidArgumentException |
| ListDeliveryStreams |  | 動く |  |
| TagDeliveryStream |  | 動く |  |
| ListTagsForDeliveryStream |  | 動く |  |
| DescribeDeliveryStream |  | 動くが応答の形が違う | 余分: DeliveryStreamDescription.LastUpdateTimestamp |
| UpdateDestination |  | 動く |  |
| StartDeliveryStreamEncryption |  | 動く |  |
| DeleteDeliveryStream |  | エミュレータだけ成功 | 本物 400 ResourceInUseException |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| CreateDeliveryStream のあと全部 ACTIVE になる | ✅ |  |  |  |
| PutRecordBatch の FailedPutCount が 0 | ✅ | 0 | 0 |  |
| direct：S3 にオブジェクトが届く | ✅ | 1 個、55 秒後 | 1 個、78 秒後 |  |
| direct：キーが <プレフィックス>YYYY/MM/DD/HH/ の形 | ✅ | direct/2026/11/28/19/probe-direct-66d60502-1-2026-11-28-19-2 | direct/2026/11/28/18/probe-direct-a1c5680f-1-2026-11-28-18-3 |  |
| direct：送った 11 件がそのまま届く | ✅ | 11 行 | 11 行 |  |
| direct：バッファ時間（60 秒）より前には届かない | ✅ | 55 秒後 | 78 秒後 |  |
| gzip：S3 にオブジェクトが届く | ✅ | 1 個、55 秒後 | 1 個、60 秒後 |  |
| gzip：gunzip すると送った 10 件になる | ✅ | 10 行 | 10 行 |  |
| dynamic：S3 にオブジェクトが届く | ✅ | 2 個、55 秒後 | 2 個、177 秒後 |  |
| dynamic：team=a/ と team=b/ に分かれる | ✅ | team=a,team=b | team=a,team=b |  |
| dynamic：team=a/ に team=a の 5 件だけが入る | ✅ | 5 行 | 5 行 |  |
| parquet：S3 にオブジェクトが届く | ✅ | 1 個、55 秒後 | 1 個、72 秒後 |  |
| parquet：Parquet として読めて 10 件ある | ✅ | 10 行 | 10 行 |  |
| parquet：列が Glue のスキーマ（id, team, tag）どおり | ✅ | id,team,tag | id,team,tag |  |
| fromks：S3 にオブジェクトが届く | ✅ | 1 個、55 秒後 | 1 個、63 秒後 |  |
| fromks：Kinesis に書いた 20 件が届く | ✅ | 20 件 | 20 件 |  |
| noperm：S3 権限のないロールでは配信されない | ✅ | 105 秒待って 0 個 | 186 秒待って 0 個 |  |

### Glue

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| GetDatabase | 存在しないデータベース | 動く | どちらも 400 EntityNotFoundException |
| CreateDatabase |  | 動く |  |
| GetDatabase |  | 動く |  |
| GetDatabases |  | 動くが応答の形が違う | 足りない: DatabaseList[].Description, DatabaseList[].LocationUri |
| CreateTable |  | 動く |  |
| GetTable |  | 動く |  |
| GetTable | 存在しないテーブル | 動く | どちらも 400 EntityNotFoundException |
| CreateTable | 同じ名前でもう一度 | 動く | どちらも 400 AlreadyExistsException |
| GetTables |  | 動く |  |
| UpdateTable |  | 動く |  |
| GetTableVersions |  | 動くが応答の形が違う | 足りない: TableVersions[].Table.Description |
| SearchTables |  | 動くが応答の形が違う | 余分: TableList[].Description |
| CreateTable | パーティション付き | 動く |  |
| CreatePartition |  | 動く |  |
| BatchCreatePartition |  | 動く |  |
| GetPartitions |  | 動くが応答の形が違う | 足りない: NextToken |
| GetPartitions | Expression で絞り込み | 動くが応答の形が違う | 足りない: NextToken |
| GetPartition |  | 動く |  |
| BatchGetPartition |  | 動く |  |
| CreatePartitionIndex |  | 動く |  |
| GetPartitionIndexes |  | 動く |  |
| BatchDeletePartition |  | 動く |  |
| CreateCrawler |  | 動く |  |
| GetCrawler |  | 動くが応答の形が違う | 余分: Crawler.CatalogId |
| StartCrawler |  | 動く |  |
| GetCrawlerMetrics |  | 動く |  |
| DeleteCrawler |  | 動く |  |
| CreateJob | boto3 だけの Spark ジョブ | 動く |  |
| GetJob |  | 動く |  |
| StartJobRun | boto3 だけの Spark ジョブ | 動く |  |
| CreateJob | Python シェルジョブ | 動く |  |
| StartJobRun | Python シェルジョブ | 動く |  |
| CreateJob | Spark の操作を一通り試すジョブ | 動く |  |
| StartJobRun | Spark の操作を一通り試すジョブ | 動く |  |
| CreateJob | S3 権限のないロールのジョブ | 動く |  |
| StartJobRun | S3 権限のないロールのジョブ | 動く |  |
| GetJobRun |  | 動くが応答の形が違う | 足りない: JobRun.DPUSeconds |
| GetJobRuns |  | 動くが応答の形が違う | 足りない: JobRuns[].DPUSeconds |
| DeleteJob |  | 動く |  |
| DeleteTable |  | 動く |  |
| DeleteDatabase |  | 動く |  |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| GetTable の列が CreateTable と同じ | ✅ | id,name,score | id,name,score |  |
| UpdateTable のあとテーブルのバージョンが 2 つになる | ✅ | 2 個 | 2 個 |  |
| GetPartitions で 5 件返る | ✅ | 5 件 | 5 件 |  |
| GetPartitions の Expression（dt >= '2026-11-04'）で 2 件に絞れる | ✅ | 2 件 | 2 件 |  |
| BatchGetPartition が、ある 2 件を返し、ない 1 件を UnprocessedKeys に入れる | ✅ | 返却 2 件 / 未処理 0 件 | 返却 2 件 / 未処理 0 件 | 本物も、ない 1 件は UnprocessedKeys に入れず返さないだけ（エミュレータと同じ） |
| クローラが完了する | ✅ | READY | READY |  |
| クローラが crawl テーブルを作る | ✅ | crawl,events,scores,spark_src | crawl,events,scores,spark_src |  |
| クローラが CSV のヘッダーと型（id bigint, name string, score bigint）を推定する | ✅ | id bigint, name string, score bigint | id bigint, name string, score bigint |  |
| boto3 だけの Spark ジョブ：SUCCEEDED になる | ✅ | SUCCEEDED | SUCCEEDED |  |
| boto3 だけの Spark ジョブ：スクリプトが S3 に結果を書く | ✅ | 1 個 | 1 個 |  |
| Python シェルジョブ：SUCCEEDED になる | ✅ | SUCCEEDED | SUCCEEDED |  |
| Python シェルジョブ：スクリプトが S3 に結果を書く | ✅ | 1 個 | 1 個 |  |
| Spark：ジョブが最後まで走り、操作ごとの結果を書き出す | ✅ | SUCCEEDED | SUCCEEDED |  |
| Spark：spark.read.csv → count | ✅ | 5 | 5 |  |
| Spark：df.select | ✅ | 5 | 5 |  |
| Spark：df.filter | ⚠️ | 0 | 3 |  |
| Spark：df.withColumn | ✅ | 5 | 5 |  |
| Spark：df.groupBy().count() | ✅ | 5 | 5 |  |
| Spark：df.join | ✅ | 5 | 5 |  |
| Spark：df.orderBy | ✅ | dave | dave |  |
| Spark：df.distinct | ✅ | 5 | 5 |  |
| Spark：spark.createDataFrame | ✅ | 1 | 1 |  |
| Spark：spark.sql | ❌ | AttributeError: 'DataFrame' object has no attribute 'createOrReplaceTempView' | 3 |  |
| Spark：pyspark.sql.functions | ✅ | 95 | 95 |  |
| Spark：df.write.csv | ✅ | written（1 個） | written（1 個） |  |
| Spark：df.write.json | ✅ | written（1 個） | written（1 個） |  |
| Spark：df.write.parquet | ✅ | written（1 個） | written（1 個） |  |
| Spark：DynamicFrame from_catalog → count | ✅ | 5 | 5 |  |
| Spark：DynamicFrame from_options（S3 の CSV） | ✅ | 5 | 5 |  |
| Spark：DynamicFrame.toDF | ✅ | 5 | 5 |  |
| Spark：ApplyMapping | ✅ | 5 | 5 |  |
| Spark：DynamicFrame.filter | ✅ | 3 | 3 |  |
| Spark：write_dynamic_frame（Parquet） | ✅ | written（1 個） | written（1 個） |  |
| Spark：Job.init / Job.commit | ✅ | committed | committed |  |
| S3 権限のないロールのジョブ：失敗する（S3 に書けない） | ✅ | FAILED Script file doesn't exist: s3://probe-glue-1c33ef93/scripts/job.py / 出力 0 個 | FAILED LAUNCH ERROR \| Glue bootstrap failed. Please refer logs for details. c / 出力 0 個 |  |

### Athena

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| GetWorkGroup | 存在しないワークグループ | 動く | どちらも 400 InvalidRequestException |
| CreateWorkGroup |  | 動く |  |
| GetWorkGroup |  | 動く |  |
| ListWorkGroups |  | 動く |  |
| ListDataCatalogs |  | 動く |  |
| ListEngineVersions |  | 動く |  |
| ListDatabases |  | 動くが応答の形が違う | 足りない: DatabaseList[].Description |
| GetDatabase |  | 動く |  |
| ListTableMetadata |  | 動く |  |
| GetTableMetadata |  | 動く |  |
| StartQueryExecution |  | 動く | （31 回中 1 回は別の結果） |
| GetQueryExecution |  | 動く |  |
| GetQueryResults |  | 動く |  |
| StartQueryExecution | テーブルがない SQL | 動く |  |
| GetQueryExecution | テーブルがない SQL | 動くが応答の形が違う | 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| StartQueryExecution | MSCK REPAIR TABLE | 動く |  |
| GetQueryExecution | MSCK REPAIR TABLE | 動くが応答の形が違う | 足りない: QueryExecution.SubstatementType / 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| GetQueryResults | MSCK REPAIR TABLE | 動くが応答の形が違う | 足りない: ResultSet.Rows[].Data |
| StartQueryExecution | DDL: CREATE DATABASE | 動く |  |
| GetQueryExecution | DDL: CREATE DATABASE | 動くが応答の形が違う | 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| GetQueryResults | DDL: CREATE DATABASE | 動く |  |
| StartQueryExecution | DDL: CREATE EXTERNAL TABLE | 動く |  |
| GetQueryExecution | DDL: CREATE EXTERNAL TABLE | 動くが応答の形が違う | 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| GetQueryResults | DDL: CREATE EXTERNAL TABLE | 動く |  |
| StartQueryExecution | CTAS | 動く |  |
| GetQueryExecution | CTAS | 動くが応答の形が違う | 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| GetQueryResults | CTAS | 動くが応答の形が違う | 足りない: ResultSet.ResultSetMetadata.ColumnInfo[].CaseSensitive, ResultSet.ResultSetMetadata.ColumnInfo[].Catalog |
| StartQueryExecution | Iceberg: CREATE TABLE | 動く |  |
| GetQueryExecution | Iceberg: CREATE TABLE | 動くが応答の形が違う | 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| GetQueryResults | Iceberg: CREATE TABLE | 動く |  |
| StartQueryExecution | Iceberg: INSERT | 動く |  |
| GetQueryExecution | Iceberg: INSERT | 動く |  |
| GetQueryResults | Iceberg: INSERT | 動くが応答の形が違う | 足りない: ResultSet.ResultSetMetadata.ColumnInfo[].CaseSensitive, ResultSet.ResultSetMetadata.ColumnInfo[].Catalog |
| StartQueryExecution | Iceberg: DROP TABLE | 動く |  |
| GetQueryExecution | Iceberg: DROP TABLE | 動くが応答の形が違う | 余分: QueryExecution.Statistics.QueryPlanningTimeInMillis |
| GetQueryResults | Iceberg: DROP TABLE | 動くが応答の形が違う | 足りない: ResultSet.Rows[].Data |
| CreateNamedQuery |  | 動く |  |
| ListNamedQueries |  | 動く |  |
| ListQueryExecutions |  | 動く |  |
| DeleteWorkGroup |  | 動く |  |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| 基本：CSV の count と sum が正しい（5 件・402） | ✅ | [['5', '402']] | [['5', '402']] |  |
| 基本：WHERE / GROUP BY / ORDER BY の結果が正しい | ✅ | [['a', '89.0'], ['b', '75.0']] | [['a', '89.0'], ['b', '75.0']] |  |
| 基本：ウィンドウ関数（row_number）が使える | ✅ | [['bob'], ['erin']] | [['bob'], ['erin']] |  |
| 基本：テーブルがない SQL は FAILED になる | ✅ | FAILED | FAILED |  |
| 基本：スキャン量（DataScannedInBytes）が 0 より大きい | ✅ | 80 バイト | 80 バイト |  |
| 基本：結果ファイル（.csv と .csv.metadata）が S3 に書かれる | ✅ | 6 個 | 6 個 |  |
| 基本：名前のない列が _col0（型は integer）になる | ✅ | _col0 / integer | _col0 / integer |  |
| 形式：JSON（OpenX JsonSerDe）のテーブルを読める | ✅ | [['2']] | [['2']] |  |
| 形式：Parquet のテーブルを読める | ✅ | [['a', '2'], ['b', '1']] | [['a', '2'], ['b', '1']] |  |
| パーティション：カタログに登録した 1 日分だけを読む（2 件） | ✅ | [['2']] | [['2']] |  |
| パーティション：パーティション列（dt）で集計できる | ✅ | [['2026-11-01', '2']] | [['2026-11-01', '2']] |  |
| パーティション：MSCK REPAIR TABLE が通る | ✅ | SUCCEEDED | SUCCEEDED |  |
| パーティション：MSCK REPAIR TABLE のあと 2 日分（3 件）になる | ✅ | [['3']] | [['3']] |  |
| 方言：approx_distinct | ❌ | FAILED: no such function: approx_distinct in SELECT approx_distinct(team) FROM "probe_6b | [['2']] |  |
| 方言：from_iso8601_timestamp / date_format | ❌ | FAILED: no such function: from_iso8601_timestamp in SELECT date_format(from_iso8601_time | [['2026/11']] |  |
| 方言：date_add と DATE リテラル | ❌ | FAILED: no such function: date_add in SELECT CAST(date_add('day', 1, __athena_temporal_l | [['2026-11-14']] |  |
| 方言：ARRAY と cardinality | ❌ | FAILED: near "[1, 2, 3]": syntax error in SELECT cardinality(ARRAY[1, 2, 3]) at offset 2 | [['3']] |  |
| 方言：CROSS JOIN UNNEST | ✅ | [['6']] | [['6']] |  |
| 方言：regexp_extract | ❌ | FAILED: no such function: regexp_extract in SELECT regexp_extract('abc123', '[0-9]+') at | [['123']] |  |
| 方言：json_extract_scalar | ❌ | FAILED: no such function: json_extract_scalar in SELECT json_extract_scalar('{"a":{"b":7 | [['7']] |  |
| 方言：max_by | ❌ | FAILED: no such function: max_by in SELECT max_by(name, score) FROM "probe_6bd76eaf.scor | [['erin']] |  |
| 方言：TRY_CAST | ❌ | FAILED: near "AS": syntax error in SELECT coalesce(TRY_CAST('abc' AS integer), -1) at of | [['-1']] |  |
| 方言：VALUES 句 | ❌ | StartQueryExecution で InvalidRequestException: line 1:30: mismatched input '1' | [['3']] |  |
| 方言："$path" 疑似列 | ✅ | [['1']] | [['1']] |  |
| 意味：0 で割るとエラーになる | ⚠️ | 成功して [[None]] を返した | FAILED |  |
| 意味：数値にできない文字列の CAST はエラーになる | ✅ | FAILED | FAILED |  |
| 意味：文字列と数値の足し算はエラーになる | ⚠️ | 成功して [['2']] を返した | FAILED |  |
| 意味：LIKE は大文字と小文字を区別する | ⚠️ | [['1']] | [['0']] |  |
| 意味：真偽値は true / false で返る | ✅ | [['true']] | [['true']] |  |
| 意味：整数どうしの割り算は整数になる | ✅ | [['3']] | [['3']] |  |
| 意味：小数リテラルは double として扱う（Athena の既定。本物で確認） | ⚠️ | [['real']] | [['double']] |  |
| 意味：文字数は文字単位で数える | ✅ | [['3']] | [['3']] |  |
| 書き込み：CREATE DATABASE が Glue に反映される | ✅ | SUCCEEDED | SUCCEEDED |  |
| 書き込み：CREATE EXTERNAL TABLE したテーブルを読める | ✅ | [['5']] | [['5']] |  |
| 書き込み：CTAS で作ったテーブルを読める | ✅ | [['3'], ['2']] | [['3'], ['2']] |  |
| 書き込み：CTAS が S3 にファイルを書く | ✅ | 1 個 | 1 個 |  |
| 書き込み：Iceberg テーブルに INSERT して読める | ❌ | FAILED: GENERIC_USER_ERROR: Detected Iceberg type table without metadata location. Pleas | [['2']] |  |

### S3 Tables

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| GetTableBucket | 存在しないテーブルバケット | 動く | どちらも 404 NotFoundException |
| CreateTableBucket |  | 動く |  |
| GetTableBucket |  | 動く |  |
| ListTableBuckets |  | 動く |  |
| CreateNamespace |  | 動く |  |
| GetNamespace |  | 動く |  |
| ListNamespaces |  | 動く |  |
| CreateTable |  | 動く |  |
| CreateTable | 同じ名前でもう一度 | 動く | どちらも 409 ConflictException |
| GetTable |  | 動く |  |
| ListTables |  | 動く |  |
| GetTableMetadataLocation |  | 動く |  |
| GetTableBucketMaintenanceConfiguration |  | 動く |  |
| PutTableBucketMaintenanceConfiguration |  | 動く |  |
| GetTableMaintenanceConfiguration |  | 動く |  |
| PutTableMaintenanceConfiguration |  | 動く |  |
| GetTableMaintenanceJobStatus |  | 動く |  |
| GetTableBucketEncryption |  | 動く |  |
| GetTableEncryption |  | 動く |  |
| PutTableBucketPolicy |  | 動く |  |
| GetTableBucketPolicy |  | 動く |  |
| RenameTable |  | 動く |  |
| DeleteTable |  | 本物だけ成功 | エミュレータ 403 AccessDeniedException |
| DeleteNamespace |  | 本物だけ成功 | エミュレータ 400 BadRequestException |
| DeleteTableBucketPolicy |  | 動く |  |
| DeleteTableBucket |  | 本物だけ成功 | エミュレータ 400 BadRequestException |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| ListTableBuckets に作ったバケットが出る | ✅ |  |  |  |
| ListTables の createdAt が日時として読める | ✅ | datetime | datetime |  |
| metadataLocation が s3:// で始まる | ✅ | s3://1a2b04ec-a1f4-4b97-952b-6b9c33ec1320--table-s3/metadata/00000-280cd98d-2d87-4295-b130-43b6aa6dca2c.metada | s3://3cd6950c-a94e-473b-ompf5kkzf9ujzo74dsi8jtcyco17euse1b--table-s3/metadata/00000-0136c23f-a14b-4a5b-9d77-5a |  |
| Iceberg REST: GET /v1/config に答える | ✅ | HTTP 200 | HTTP 200 |  |
| Iceberg REST: 名前空間の一覧に答える | ✅ | HTTP 200 | HTTP 200 |  |
| Iceberg REST: loadTable に答える | ✅ | HTTP 200 | HTTP 200 |  |
| Iceberg REST: loadTable のスキーマが CreateTable と同じ | ✅ | id,event,ts | id,event,ts |  |
| PyIceberg で追記して読み戻せる | ❌ | OSError: When initiating multiple part upload for key 'data/00000-0-417495a8-02e9-43e2-b300-4f8c5cdd1659.parqu | 1 行 |  |

### EMR Serverless

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| GetApplication | 存在しないアプリケーション | 動く | どちらも 404 ResourceNotFoundException |
| CreateApplication |  | 動く |  |
| GetApplication |  | 動くが応答の形が違う | 足りない: application.schedulerConfiguration, application.schedulerConfiguration.maxConcurrentRuns, application.sc |
| ListApplications |  | 動く |  |
| UpdateApplication |  | 動くが応答の形が違う | 足りない: application.schedulerConfiguration, application.schedulerConfiguration.maxConcurrentRuns, application.sc |
| StartApplication |  | 動く |  |
| StartJobRun |  | 動く |  |
| GetJobRun |  | 動く |  |
| ListJobRuns |  | 動く |  |
| GetDashboardForJobRun |  | 動く |  |
| TagResource |  | 動く |  |
| ListTagsForResource |  | 動く |  |
| StopApplication |  | 動く |  |
| DeleteApplication |  | 動く |  |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| CreateApplication のあと CREATED になる | ✅ | CREATED | CREATED |  |
| StartApplication のあと STARTED になる | ✅ | STARTED | STARTED |  |
| Spark ジョブが SUCCESS になる | ✅ | SUCCESS | SUCCESS |  |
| ジョブのスクリプトが S3 に結果を書く | ✅ | 2 個 | 2 個 |  |

### Redshift Data API

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| DescribeStatement | 存在しないステートメント | 動く | どちらも 400 ResourceNotFoundException |
| CreateNamespace | 準備 | 動く |  |
| CreateWorkgroup | 準備 | 動くが応答の形が違う | 足りない: workgroup.configParameters[].parameterKey, workgroup.configParameters[].parameterValue / 余分: workgroup.e |
| ExecuteStatement | DDL | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement | DDL | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| ExecuteStatement | INSERT | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement | INSERT | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| ExecuteStatement | SELECT | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement | SELECT | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| GetStatementResult | SELECT | 動くが応答の形が違う | 足りない: ColumnMetadata[].schemaName, ColumnMetadata[].tableName |
| ExecuteStatement | パラメータ付き | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement | パラメータ付き | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| GetStatementResult | パラメータ付き | 動く |  |
| ExecuteStatement |  | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement |  | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| GetStatementResult |  | 動くが応答の形が違う | 足りない: ColumnMetadata[].schemaName, ColumnMetadata[].tableName |
| ExecuteStatement | テーブルがない SQL | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement | テーブルがない SQL | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| BatchExecuteStatement |  | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| ListDatabases |  | 動く |  |
| ListSchemas |  | 動く |  |
| ListTables |  | 動く |  |
| DescribeTable |  | 動くが応答の形が違う | 余分: ColumnList[].label |
| ListStatements |  | 動くが応答の形が違う | 余分: Statements[].IsBatchStatement |
| ExecuteStatement | DROP | 動くが応答の形が違う | 余分: RedshiftPid, Status |
| DescribeStatement | DROP | 動くが応答の形が違う | 余分: ExecutionMode, RedshiftQueryUuid |
| DeleteWorkgroup | 準備 | 動くが応答の形が違う | 足りない: workgroup.configParameters[].parameterKey, workgroup.configParameters[].parameterValue, workgroup.endpoi |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| ワークグループが AVAILABLE になる | ✅ | AVAILABLE | AVAILABLE |  |
| 固有：DISTKEY / SORTKEY 付きの CREATE TABLE が通る | ✅ | [] | [] |  |
| 基本：INSERT が通る | ✅ | [] | [] |  |
| 基本：SELECT の count と sum が正しい（5 件・402） | ✅ | [[5, 402]] | [[5, 402]] |  |
| 基本：パラメータ付きの SQL（:team）が正しい結果を返す | ✅ | [[60], [75]] | [[60], [75]] |  |
| 基本：ウィンドウ関数（row_number）が使える | ✅ | [[2], [5]] | [[2], [5]] |  |
| 基本：テーブルがない SQL は FAILED になる | ✅ | FAILED | FAILED |  |
| 基本：BatchExecuteStatement が FINISHED になり、文ごとの結果（3 つ）を持つ | ✅ | FINISHED / SubStatements 3 個 | FINISHED / SubStatements 3 個 |  |
| 固有：LISTAGG ... WITHIN GROUP | ❌ | FAILED: near "(": syntax error in SELECT team, listagg(CAST(id AS varchar), ',') WITHIN | [['a', '1,3,5'], ['b', '2,4']] |  |
| 固有：NVL と LEN | ✅ | [[5, 3]] | [[5, 3]] |  |
| 固有：:: によるキャスト | ✅ | [[43]] | [[43]] |  |
| 固有：GETDATE() | ✅ | [[1]] | [[1]] |  |
| 固有：DATEADD / DATEDIFF | ❌ | FAILED: invalid input syntax for type timestamp: "2026" | [[7]] |  |
| 意味：0 で割るとエラーになる | ⚠️ | 成功して [[None]] を返した | FAILED |  |
| 意味：数値にできない文字列の CAST はエラーになる | ⚠️ | 成功して [[0]] を返した | FAILED |  |
| 意味：LIKE は大文字と小文字を区別する | ⚠️ | [[3]] | [[0]] |  |
| 意味：varchar(8) に 9 文字は入らない | ⚠️ | 成功して [] を返した | FAILED |  |
| 意味：整数どうしの割り算は整数になる | ✅ | [[3]] | [[3]] |  |

### IAM の評価（権限のないロールで呼ぶ）

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| AssumeRole | 信頼ポリシーで許可されていないロール | 動く | どちらも 403 AccessDenied |
| AssumeRole |  | 動く |  |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| STS：信頼ポリシーで許可していないロールは引き受けられない | ✅ | AccessDenied | AccessDenied |  |
| 権限なし → S3：PutObject が拒否される | ✅ | AccessDenied | AccessDenied |  |
| 権限なし → S3：GetObject が拒否される | ✅ | AccessDenied | AccessDenied |  |
| 権限なし → S3：ListBuckets が拒否される | ✅ | AccessDenied | AccessDenied |  |
| 権限なし → Kinesis：ListStreams が拒否される | ✅ | AccessDeniedException | AccessDeniedException |  |
| 権限なし → Kinesis：CreateStream が拒否される | ✅ | AccessDeniedException | AccessDeniedException |  |
| 権限なし → Firehose：ListDeliveryStreams が拒否される | ⚠️ | 成功した | AccessDeniedException |  |
| 権限なし → Glue：GetDatabases が拒否される | ✅ | AccessDeniedException | AccessDeniedException |  |
| 権限なし → Athena：ListWorkGroups が拒否される | ⚠️ | 成功した | AccessDeniedException |  |
| 権限なし → S3 Tables：ListTableBuckets が拒否される | ⚠️ | 成功した | AccessDeniedException |  |
| 権限なし → EMR Serverless：ListApplications が拒否される | ⚠️ | 成功した | AccessDeniedException |  |
| 権限なし → Redshift Data：ListStatements が拒否される | ⚠️ | 成功した | AccessDeniedException |  |
| GetObject だけ許可 → S3：GetObject は通る | ✅ | 成功した | 成功した |  |
| GetObject だけ許可 → S3：PutObject は拒否される | ✅ | AccessDenied | AccessDenied |  |
| バケットポリシーの Deny → 管理者の S3：GetObject も拒否される | ✅ | AccessDenied | AccessDenied |  |

### 通し（Kinesis → Firehose → S3 → Glue → Athena）

| API | 条件 | 判定 | 補足 |
|---|---|---|---|
| CreateStream |  | 動く |  |
| CreateDeliveryStream | json | 動く |  |
| CreateDeliveryStream | parquet | 動く |  |
| PutRecords |  | 動く |  |
| CreateCrawler |  | 動く |  |
| StartCrawler |  | 動く |  |
| StartQueryExecution |  | 動く |  |
| GetQueryExecution |  | 動く |  |
| GetQueryResults |  | 動く |  |

**動いたかの確認**

| 確認 | 判定（本物を正解） | エミュレータの値 | 本物の値 | 補足 |
|---|---|---|---|---|
| 取り込み：Kinesis に 30 件書ける | ✅ |  |  |  |
| 取り込み：JSON の経路で 30 件が dt=YYYY-MM-DD/ の下に届く | ✅ | 30 件 / 1 個 | 30 件 / 2 個 |  |
| 取り込み：Parquet の経路でオブジェクトが届く | ✅ | 1 個 | 2 個 |  |
| カタログ：クローラが json テーブルを作り、dt をパーティションキーにする | ✅ | 列 ['id', 'team'] / パーティションキー ['dt'] | 列 ['id', 'team'] / パーティションキー ['dt'] |  |
| カタログ：クローラが今日のパーティションを 1 つ登録する | ✅ | 1 個 | 1 個 |  |
| クエリ：JSON の経路を Athena で数えると 30 件 | ✅ | [['30']] | [['30']] |  |
| クエリ：JSON の経路を team で集計できる | ✅ | [['a', '15'], ['b', '15']] | [['a', '15'], ['b', '15']] |  |
| クエリ：Parquet の経路を Athena で数えると 30 件 | ✅ | [['30']] | [['30']] |  |

