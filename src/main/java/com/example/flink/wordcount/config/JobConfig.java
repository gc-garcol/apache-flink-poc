package com.example.flink.wordcount.config;

import java.util.HashMap;
import java.util.Map;

/**
 * Tham số của job, đọc từ command line.
 *
 * <p>Args: --bootstrap-servers host:port --input-topic t --output-topic t --group-id g [--local-ui]
 */
public record JobConfig(
        String bootstrapServers,
        String inputTopic,
        String outputTopic,
        String groupId,
        boolean localUi) {

    public static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092";
    public static final String DEFAULT_INPUT_TOPIC = "words-input";
    public static final String DEFAULT_OUTPUT_TOPIC = "word-count-output";
    public static final String DEFAULT_GROUP_ID = "flink-word-count";

    public static JobConfig fromArgs(String[] args) {
        Map<String, String> params = parseArgs(args);
        return new JobConfig(
                params.getOrDefault("bootstrap-servers", DEFAULT_BOOTSTRAP_SERVERS),
                params.getOrDefault("input-topic", DEFAULT_INPUT_TOPIC),
                params.getOrDefault("output-topic", DEFAULT_OUTPUT_TOPIC),
                params.getOrDefault("group-id", DEFAULT_GROUP_ID),
                params.containsKey("local-ui"));
    }

    static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                String key = args[i].substring(2);
                boolean hasValue = i + 1 < args.length && !args[i + 1].startsWith("--");
                map.put(key, hasValue ? args[++i] : "true");
            }
        }
        return map;
    }
}
