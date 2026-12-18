package com.example.flink.wordcount.config;

import org.apache.flink.api.java.tuple.Tuple2;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigTest {

    @Test
    void sinkProducerDisablesIdempotenceAndKeepsOrdering() {
        // kafka-clients 4.2.0: producer idempotent nhận COORDINATOR_NOT_AVAILABLE cho InitProducerId
        // sẽ gửi FindCoordinator với key null -> NPE lặp lại trong Sender, sink treo.
        // AT_LEAST_ONCE không cần idempotence; max.in.flight=1 giữ thứ tự running count theo key.
        assertThat(KafkaConfig.sinkProducerProperties())
                .containsEntry("enable.idempotence", "false")
                .containsEntry("acks", "all")
                .containsEntry("max.in.flight.requests.per.connection", "1");
    }

    @Test
    void serializesWordAsKeyAndCountAsValue() {
        Tuple2<String, Long> record = Tuple2.of("chào", 42L);

        assertThat(new String(new KafkaConfig.WordSerializer().serialize(record), StandardCharsets.UTF_8))
                .isEqualTo("chào");
        assertThat(new String(new KafkaConfig.CountSerializer().serialize(record), StandardCharsets.UTF_8))
                .isEqualTo("42");
    }
}
