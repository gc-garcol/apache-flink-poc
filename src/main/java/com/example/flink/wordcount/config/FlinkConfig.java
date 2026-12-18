package com.example.flink.wordcount.config;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.file.Path;
import java.time.Duration;

/**
 * Tạo và cấu hình {@link StreamExecutionEnvironment}.
 *
 * <p>Checkpoint (interval, storage, state backend, retention...) KHÔNG đặt trong code khi chạy trên
 * cluster: config trong code ghi đè config của cluster, muốn đổi lại phải build lại jar. Cluster
 * Docker đọc từ {@code FLINK_PROPERTIES} trong docker-compose.yml. Code chỉ giữ những gì là
 * "hợp đồng" với state đã lưu: max parallelism (ở đây) và UID của operator (trong job).
 */
public final class FlinkConfig {

    /**
     * Số key group của keyed state. Đổi giá trị này thì savepoint cũ không restore được, nên cố định
     * trong code thay vì để mặc định (mặc định phụ thuộc parallelism lúc chạy lần đầu).
     */
    public static final int MAX_PARALLELISM = 128;
    public static final int LOCAL_UI_PORT = 8081;
    public static final Duration LOCAL_CHECKPOINT_INTERVAL = Duration.ofSeconds(10);

    private FlinkConfig() {
    }

    public static StreamExecutionEnvironment createEnvironment(JobConfig config) {
        StreamExecutionEnvironment env = config.localUi()
                ? StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(localConfiguration())
                : StreamExecutionEnvironment.getExecutionEnvironment();
        env.setMaxParallelism(MAX_PARALLELISM);
        return env;
    }

    /**
     * Chạy trong IntelliJ: MiniCluster + Web UI tại http://localhost:8081, checkpoint ra
     * {@code build/checkpoints} (hashmap state backend, không cần S3).
     */
    static Configuration localConfiguration() {
        Configuration conf = new Configuration();
        conf.set(RestOptions.PORT, LOCAL_UI_PORT);
        conf.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, LOCAL_CHECKPOINT_INTERVAL);
        conf.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);
        conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                Path.of("build", "checkpoints").toAbsolutePath().toUri().toString());
        return conf;
    }
}
