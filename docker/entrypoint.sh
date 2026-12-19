#!/bin/bash
set -euo pipefail

wait_for_hdfs() {
  until hdfs dfs -ls / >/dev/null 2>&1; do sleep 2; done
  hdfs dfsadmin -safemode wait >/dev/null
}

case "${1:?role required}" in
  namenode)
    [ -d /hadoop/name/current ] || hdfs namenode -format -nonInteractive
    exec hdfs namenode
    ;;
  resourcemanager)
    exec yarn resourcemanager
    ;;
  worker)
    # DataNode and NodeManager share a container so tasks can run next to their data
    hdfs --daemon start datanode
    exec yarn nodemanager
    ;;
  history)
    wait_for_hdfs
    hdfs dfs -mkdir -p /spark-logs /tmp/logs
    mapred --daemon start historyserver
    exec spark-class org.apache.spark.deploy.history.HistoryServer
    ;;
  *)
    exec "$@"
    ;;
esac
