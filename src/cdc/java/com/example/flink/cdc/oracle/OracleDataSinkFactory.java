package com.example.flink.cdc.oracle;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.sink.DataSink;

import java.util.Set;

import static com.example.flink.cdc.oracle.OracleDataSinkOptions.BATCH_SIZE;
import static com.example.flink.cdc.oracle.OracleDataSinkOptions.FLUSH_INTERVAL;
import static com.example.flink.cdc.oracle.OracleDataSinkOptions.MAX_RETRIES;
import static com.example.flink.cdc.oracle.OracleDataSinkOptions.PASSWORD;
import static com.example.flink.cdc.oracle.OracleDataSinkOptions.SCHEMA;
import static com.example.flink.cdc.oracle.OracleDataSinkOptions.URL;
import static com.example.flink.cdc.oracle.OracleDataSinkOptions.USERNAME;

/** {@code sink: type: oracle-jdbc} — đăng ký qua META-INF/services. */
public class OracleDataSinkFactory implements DataSinkFactory {

    public static final String IDENTIFIER = "oracle-jdbc";

    @Override
    public DataSink createDataSink(Context context) {
        Configuration c = context.getFactoryConfiguration();
        return new OracleDataSink(new OracleSinkConfig(
                c.get(URL), c.get(USERNAME), c.get(PASSWORD), c.get(SCHEMA),
                c.get(BATCH_SIZE), c.get(FLUSH_INTERVAL), c.get(MAX_RETRIES)));
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(URL, USERNAME, PASSWORD);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(SCHEMA, BATCH_SIZE, FLUSH_INTERVAL, MAX_RETRIES);
    }
}
