#!/usr/bin/env bash
set -euo pipefail
umask 077
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="src:."
jars=$HOME/.ivy2.5.2/jars
export PYSPARK_SUBMIT_ARGS="--jars $jars/org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar,$jars/org.apache.iceberg_iceberg-aws-bundle-1.10.0.jar,$jars/org.apache.hadoop_hadoop-aws-3.4.1.jar,$jars/software.amazon.awssdk_bundle-2.24.6.jar pyspark-shell"
exec .venv/bin/python -u tests/validation/r5_final.py "$@"
