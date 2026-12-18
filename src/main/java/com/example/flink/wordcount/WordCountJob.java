package com.example.flink.wordcount;

import com.example.flink.wordcount.config.FlinkConfig;
import com.example.flink.wordcount.config.JobConfig;
import com.example.flink.wordcount.config.KafkaConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Kafka (Redpanda) word count.
 *
 * <pre>
 * input topic  : text lines
 * output topic : key = word, value = running count
 * </pre>
 *
 * Tham số: xem {@link JobConfig}.
 */
public class WordCountJob {

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromArgs(args);
        StreamExecutionEnvironment env = FlinkConfig.createEnvironment(config);
        buildJob(env, config);
        env.execute("word-count");
    }

    /**
     * Dựng toàn bộ job graph (source -> word count -> sink).
     *
     * <p>Mỗi operator có {@code uid} cố định: state trong checkpoint/savepoint được map theo UID, nên
     * sửa code (thêm/bớt operator, đổi chaining) vẫn restore được. Cluster đặt
     * {@code pipeline.auto-generate-uids: false} để từ chối job thiếu UID. Đừng đổi UID đã chạy
     * production — state của operator đó sẽ không restore được.
     */
    static void buildJob(StreamExecutionEnvironment env, JobConfig config) {
        DataStream<String> lines = env
                .fromSource(KafkaConfig.source(config), WatermarkStrategy.noWatermarks(), "kafka-source")
                .uid("kafka-source");
        wordCount(lines)
                .sinkTo(KafkaConfig.sink(config))
                .name("kafka-sink")
                .uid("kafka-sink");
    }

    /** Logic thuần của pipeline, tách riêng để test không cần Kafka. */
    public static DataStream<Tuple2<String, Long>> wordCount(DataStream<String> lines) {
        return lines
                .flatMap(new Tokenizer())
                .returns(Types.TUPLE(Types.STRING, Types.LONG))
                .name("tokenize")
                .uid("tokenize")
                .keyBy(t -> t.f0)
                .sum(1)
                .name("count")
                .uid("count");
    }
}
