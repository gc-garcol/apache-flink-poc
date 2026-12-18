package com.example.flink.cdc.oracle;

import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.common.sink.EventSinkProvider;
import org.apache.flink.cdc.common.sink.FlinkSinkProvider;
import org.apache.flink.cdc.common.sink.MetadataApplier;

/** Pipeline sink Oracle: writer ghi dữ liệu + MetadataApplier áp dụng DDL. */
public class OracleDataSink implements DataSink {

    private final OracleSinkConfig config;

    public OracleDataSink(OracleSinkConfig config) {
        this.config = config;
    }

    @Override
    public EventSinkProvider getEventSinkProvider() {
        return FlinkSinkProvider.of(new OracleEventSink(config));
    }

    @Override
    public MetadataApplier getMetadataApplier() {
        return new OracleMetadataApplier(config);
    }
}
