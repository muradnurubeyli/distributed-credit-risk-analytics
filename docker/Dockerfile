FROM maven:3.9-eclipse-temurin-11 AS mapreduce-build
WORKDIR /build
COPY mapreduce/pom.xml .
RUN mvn -q -B dependency:go-offline
COPY mapreduce/src src
RUN mvn -q -B package

FROM eclipse-temurin:11-jdk-jammy
ARG HADOOP_VERSION=3.4.3
ARG SPARK_VERSION=3.5.10
ARG APACHE_MIRROR=https://dlcdn.apache.org

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl procps python3 python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir numpy==1.26.4 matplotlib==3.9.4 pytest==8.3.5

# TARGETARCH picks the native Hadoop build, so nothing runs under emulation
ARG TARGETARCH
RUN set -eux; \
    suffix=""; [ "$TARGETARCH" = "arm64" ] && suffix="-aarch64"; \
    fetch() { \
      curl -fsSL --retry 5 -o "/tmp/$2" "$APACHE_MIRROR/$1/$2"; \
      sum="$(curl -fsSL "https://downloads.apache.org/$1/$2.sha512" | grep -oE '[0-9a-f]{128}')"; \
      echo "$sum  /tmp/$2" | sha512sum -c -; \
    }; \
    fetch "hadoop/common/hadoop-$HADOOP_VERSION" "hadoop-$HADOOP_VERSION$suffix.tar.gz"; \
    fetch "spark/spark-$SPARK_VERSION" "spark-$SPARK_VERSION-bin-hadoop3.tgz"; \
    tar -xzf /tmp/hadoop-*.tar.gz -C /opt && mv /opt/hadoop-* /opt/hadoop; \
    tar -xzf /tmp/spark-*.tgz -C /opt && mv /opt/spark-* /opt/spark; \
    rm -rf /tmp/*.tar.gz /tmp/*.tgz /opt/hadoop/share/doc

ENV HADOOP_HOME=/opt/hadoop \
    SPARK_HOME=/opt/spark \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=$PATH:/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin \
    PYTHONPATH=/app/spark \
    PYSPARK_PYTHON=python3

RUN echo "export JAVA_HOME=$JAVA_HOME" >> "$HADOOP_CONF_DIR/hadoop-env.sh"
COPY docker/conf/*.xml $HADOOP_CONF_DIR/
COPY docker/conf/spark-defaults.conf docker/conf/log4j2.properties /opt/spark/conf/
COPY --chmod=755 docker/entrypoint.sh /entrypoint.sh
COPY --from=mapreduce-build /build/target/riskbytes-mapreduce.jar /opt/jobs/

WORKDIR /app
ENTRYPOINT ["/entrypoint.sh"]
