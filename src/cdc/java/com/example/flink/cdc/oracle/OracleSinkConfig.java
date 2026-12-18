package com.example.flink.cdc.oracle;

import java.io.Serializable;
import java.time.Duration;

/**
 * Cấu hình sink Oracle (đọc từ block {@code sink:} của pipeline YAML, xem {@link OracleDataSinkOptions}).
 *
 * @param targetSchema schema (owner) đích; null = giữ schema của bảng nguồn
 */
public record OracleSinkConfig(
        String url,
        String username,
        String password,
        String targetSchema,
        int batchSize,
        Duration flushInterval,
        int maxRetries) implements Serializable {
}
