package com.example.flink.cdc.oracle;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.cdc.common.event.Event;

/** Flink Sink V2 nhận {@link Event} của pipeline (schema change + data change). */
class OracleEventSink implements Sink<Event> {

    private final OracleSinkConfig config;

    OracleEventSink(OracleSinkConfig config) {
        this.config = config;
    }

    @Override
    public SinkWriter<Event> createWriter(WriterInitContext context) {
        return new OracleEventWriter(config);
    }
}
