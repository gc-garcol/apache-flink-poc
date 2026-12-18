package com.example.flink.wordcount.config;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class FlinkConfigTest {

    @Test
    void localConfigurationCheckpointsToBuildDirectory() {
        Configuration conf = FlinkConfig.localConfiguration();

        assertThat(conf.get(CheckpointingOptions.CHECKPOINTING_INTERVAL)).isEqualTo(Duration.ofSeconds(10));
        assertThat(conf.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY))
                .startsWith("file:/")
                .contains("/build/checkpoints");
    }

    @Test
    void clusterEnvironmentLeavesCheckpointingToClusterConfig() {
        var env = FlinkConfig.createEnvironment(new JobConfig("b:9092", "in", "out", "g", false));

        assertThat(env.getCheckpointConfig().isCheckpointingEnabled()).isFalse();
        assertThat(env.getMaxParallelism()).isEqualTo(FlinkConfig.MAX_PARALLELISM);
    }
}
