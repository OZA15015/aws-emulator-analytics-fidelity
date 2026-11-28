#!/usr/bin/env bash
# 本物の AWS に probe- / probe_ で始まるリソースが残っていないか一覧する（消すのは確認してから手で）。
set -u
export AWS_REGION="${PROBE_REGION:-ap-northeast-1}"
echo "== Kinesis";        aws kinesis list-streams --query "StreamNames[?starts_with(@,'probe')]"
echo "== Firehose";       aws firehose list-delivery-streams --query "DeliveryStreamNames[?starts_with(@,'probe')]"
echo "== Glue DB";        aws glue get-databases --query "DatabaseList[?starts_with(Name,'probe')].Name"
echo "== Glue jobs";      aws glue list-jobs --query "JobNames[?starts_with(@,'probe')]"
echo "== Glue crawlers";  aws glue list-crawlers --query "CrawlerNames[?starts_with(@,'probe')]"
echo "== Athena WG";      aws athena list-work-groups --query "WorkGroups[?starts_with(Name,'probe')].Name"
echo "== S3 Tables";      aws s3tables list-table-buckets --query "tableBuckets[?starts_with(name,'probe')].arn"
echo "== EMR Serverless"; aws emr-serverless list-applications --query "applications[?starts_with(name,'probe')].[id,state]"
echo "== Redshift WG";    aws redshift-serverless list-workgroups --query "workgroups[?starts_with(workgroupName,'probe')].workgroupName"
echo "== Redshift NS";    aws redshift-serverless list-namespaces --query "namespaces[?starts_with(namespaceName,'probe')].namespaceName"
echo "== S3";             aws s3api list-buckets --query "Buckets[?starts_with(Name,'probe')].Name"
echo "== IAM roles";      aws iam list-roles --query "Roles[?starts_with(RoleName,'probe')].RoleName"
