package com.example.flink.wordcount.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class JobConfigTest {

    @Test
    void usesDefaultsWhenNoArgs() {
        assertThat(JobConfig.fromArgs(new String[0])).isEqualTo(new JobConfig(
                "localhost:19092", "words-input", "word-count-output", "flink-word-count", false));
    }

    @Test
    void readsArgsAndFlags() {
        JobConfig config = JobConfig.fromArgs(new String[]{
                "--bootstrap-servers", "redpanda:9092", "--input-topic", "in", "--local-ui"});

        assertThat(config.bootstrapServers()).isEqualTo("redpanda:9092");
        assertThat(config.inputTopic()).isEqualTo("in");
        assertThat(config.outputTopic()).isEqualTo("word-count-output");
        assertThat(config.localUi()).isTrue();
    }
}
