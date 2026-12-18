package com.example.flink.cdc.oracle;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;

import java.time.Duration;

/** Option của block {@code sink:} khi {@code type: oracle-jdbc}. */
public final class OracleDataSinkOptions {

    public static final ConfigOption<String> URL = ConfigOptions.key("url").stringType().noDefaultValue()
            .withDescription("JDBC URL Oracle đích, vd. jdbc:oracle:thin:@//host:1521/FREEPDB1");
    public static final ConfigOption<String> USERNAME = ConfigOptions.key("username").stringType().noDefaultValue();
    public static final ConfigOption<String> PASSWORD = ConfigOptions.key("password").stringType().noDefaultValue();
    public static final ConfigOption<String> SCHEMA = ConfigOptions.key("schema").stringType().noDefaultValue()
            .withDescription("Schema (owner) đích. Mặc định: giữ schema của bảng nguồn.");
    public static final ConfigOption<Integer> BATCH_SIZE = ConfigOptions.key("sink.buffer-flush.max-rows")
            .intType().defaultValue(1000);
    public static final ConfigOption<Duration> FLUSH_INTERVAL = ConfigOptions.key("sink.buffer-flush.interval")
            .durationType().defaultValue(Duration.ofSeconds(1));
    public static final ConfigOption<Integer> MAX_RETRIES = ConfigOptions.key("sink.max-retries")
            .intType().defaultValue(3);

    private OracleDataSinkOptions() {
    }
}
