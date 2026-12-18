# Flink 2.2 + Flink CDC 3.7 CLI (flink-cdc.sh) để submit pipeline YAML.
# Flink CDC 3.7 Pipeline chỉ hỗ trợ Flink 1.20 / 2.2.
FROM flink:2.2.2-java21

ARG FLINK_CDC_VERSION=3.7.0
ARG FLINK_CDC_FLINK=2.2
ARG FLINK_CDC_SHA512=112683a74bb0395f162efc2c79986d6c951812731b5f7f4669f3025b0e8f812ace592e262379a5bea1f49d28c71e0604102ec02d7bcf7f281515c5da4e1248ab

# Image gốc chạy bằng user flink; cài vào /opt cần root, xong thì trả lại user flink.
USER root
RUN set -eux; \
    tgz="flink-cdc-${FLINK_CDC_VERSION}-${FLINK_CDC_FLINK}-bin.tar.gz"; \
    wget -q "https://archive.apache.org/dist/flink/flink-cdc-${FLINK_CDC_VERSION}/${tgz}"; \
    echo "${FLINK_CDC_SHA512}  ${tgz}" | sha512sum -c -; \
    tar -xzf "${tgz}" -C /opt; \
    mv "/opt/flink-cdc-${FLINK_CDC_VERSION}-${FLINK_CDC_FLINK}" /opt/flink-cdc; \
    rm "${tgz}"; \
    mkdir -p /opt/flink-cdc/lib/connectors /opt/flink-cdc/log; \
    chown -R flink:flink /opt/flink-cdc

# Oracle JDBC driver ở lib/ của Flink (parent classloader), kèm classloader.parent-first-patterns
# "oracle." trong config: nếu driver chỉ nằm trong jar của job, sau mỗi lần restart DriverManager
# vẫn giữ driver của classloader cũ -> "No suitable driver found". Bản 19.3 = bản Flink CDC build cùng.
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; \
    cd /opt/flink/lib; \
    wget -q "${MAVEN}/com/oracle/database/jdbc/ojdbc8/19.3.0.0/ojdbc8-19.3.0.0.jar"; \
    echo "967c0b1a2d5b1435324de34a9b8018d294f8f47b  ojdbc8-19.3.0.0.jar" | sha1sum -c -; \
    wget -q "${MAVEN}/com/oracle/database/xml/xdb/19.3.0.0/xdb-19.3.0.0.jar"; \
    echo "cf09b941f6d84bdac4c6de2e791f054d2e19dfb7  xdb-19.3.0.0.jar" | sha1sum -c -; \
    chown flink:flink ojdbc8-19.3.0.0.jar xdb-19.3.0.0.jar

USER flink
ENV FLINK_CDC_HOME=/opt/flink-cdc
