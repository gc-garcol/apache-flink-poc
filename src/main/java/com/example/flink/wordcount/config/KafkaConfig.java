package com.example.flink.wordcount.config;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/** Kafka (Redpanda) source và sink của job. */
public final class KafkaConfig {

    private KafkaConfig() {
    }

    /** Đọc từng dòng text từ input topic, bắt đầu từ offset sớm nhất. */
    public static KafkaSource<String> source(JobConfig config) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.inputTopic())
                .setGroupId(config.groupId())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    /** Ghi (word, count) ra output topic: key = word, value = count. */
    public static KafkaSink<Tuple2<String, Long>> sink(JobConfig config) {
        return KafkaSink.<Tuple2<String, Long>>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setRecordSerializer(KafkaRecordSerializationSchema.<Tuple2<String, Long>>builder()
                        .setTopic(config.outputTopic())
                        .setKeySerializationSchema(new WordSerializer())
                        .setValueSerializationSchema(new CountSerializer())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setKafkaProducerConfig(sinkProducerProperties())
                .build();
    }

    /**
     * Config producer cho sink AT_LEAST_ONCE.
     *
     * <p>Tắt idempotence (mặc định bật từ kafka-clients 3.0): với kafka-clients 4.2.0, khi broker trả
     * NOT_COORDINATOR/COORDINATOR_NOT_AVAILABLE cho InitProducerId (vd. Redpanda vừa khởi động),
     * producer idempotent gửi FindCoordinator với key null -> NPE lặp lại trong Sender và sink treo.
     * At-least-once vốn chấp nhận duplicate nên không cần idempotence; giới hạn 1 in-flight request
     * để retry không làm đảo thứ tự running count của cùng một key.
     */
    static Properties sinkProducerProperties() {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        return props;
    }

    // Dùng class có tên thay vì lambda: KafkaSink cần suy ra kiểu generic (lineage) lúc build graph.
    static final class WordSerializer implements SerializationSchema<Tuple2<String, Long>> {
        @Override
        public byte[] serialize(Tuple2<String, Long> t) {
            return t.f0.getBytes(StandardCharsets.UTF_8);
        }
    }

    static final class CountSerializer implements SerializationSchema<Tuple2<String, Long>> {
        @Override
        public byte[] serialize(Tuple2<String, Long> t) {
            return String.valueOf(t.f1).getBytes(StandardCharsets.UTF_8);
        }
    }
}
