# Flink PoC: Word Count (Kafka/Redpanda)

Đọc các dòng text từ topic `words-input`, đếm số lần xuất hiện của từng từ (running count), rồi ghi ra topic `word-count-output` (key = từ, value = count).

```
Redpanda[words-input] ─▶ Tokenizer ─▶ keyBy(word) ─▶ sum ─▶ Redpanda[word-count-output]
```

| Thành phần | Dùng để |
|---|---|
| IntelliJ | viết code, unit test, debug local (MiniCluster) |
| Gradle Kotlin DSL | quản lý dependency Flink, build fat-jar |
| Docker Compose | Redpanda (Kafka API) + Redpanda Console |
| Flink standalone (Docker, profile `flink`) | integration test |
| Remote debug (JDWP) | debug job đang chạy trên cluster |
| RustFS (Docker, profile `flink`) | S3-compatible storage cho checkpoint/savepoint |

**Phiên bản:** Flink 2.3.1, flink-connector-kafka 5.1.0-2.3, Java 21 (Gradle toolchain tự tìm JDK 21), Redpanda v26.1.

## Cấu trúc

```
build.gradle.kts            # dependencies, shadowJar, task integrationTest
docker-compose.yml          # redpanda, console, jobmanager/taskmanager (profile flink)
docker-compose.debug.yml    # override bật JDWP (TM :5005, JM :5006)
scripts/submit-job.sh       # submit fat-jar lên cluster Docker
scripts/integration-test.sh # test end-to-end
src/main/java/.../WordCountJob.java  # main, buildJob(), wordCount()
src/main/java/.../config/            # JobConfig (args), FlinkConfig (env, checkpoint), KafkaConfig (source, sink)
src/main/java/.../Tokenizer.java
src/test/java/...           # unit test + test pipeline trên MiniCluster
.run/                       # run configuration có sẵn cho IntelliJ
```

## Cổng

| Cổng | Dịch vụ |
|---|---|
| `localhost:19092` | Kafka API của Redpanda (từ host) — trong Docker network là `redpanda:9092` |
| `localhost:8080` | Redpanda Console |
| `localhost:8081` | Flink Web UI (cluster Docker, **hoặc** MiniCluster khi chạy local). Nếu đang chạy job trong IntelliJ, đổi port của cluster Docker bằng `FLINK_UI_PORT=28081` |
| `localhost:9000` / `9001` | RustFS S3 API / RustFS Console (user `flinkadmin` / `flinkadmin-secret`) |
| `5005` / `5006` | JDWP của TaskManager / JobManager (chỉ khi bật override debug) |

## Development

### 1. Chạy Redpanda

```bash
docker compose up -d          # redpanda + console, tự tạo 2 topic
```

### 2. Unit test

```bash
./gradlew test
```

- `TokenizerTest`: test hàm thuần, không cần Flink runtime.
- `WordCountPipelineTest`: chạy `wordCount()` trên MiniCluster với input bounded (`env.fromData`), và dựng toàn bộ job graph Kafka source/sink (không cần Kafka chạy) để bắt lỗi cấu hình sớm.

Trong IntelliJ: mở thư mục bằng **Open** (import Gradle), rồi bấm ▶ cạnh class test.

### 3. Chạy job local (MiniCluster)

```bash
./gradlew run                 # = --bootstrap-servers localhost:19092 --local-ui
```

Hoặc trong IntelliJ chọn run config **WordCountJob (local)** rồi bấm Run/Debug. Web UI: http://localhost:8081.

Gửi dữ liệu và xem kết quả:

```bash
docker compose exec redpanda rpk topic produce words-input       # gõ từng dòng, Ctrl+C để thoát
docker compose exec redpanda rpk topic consume word-count-output -f '%k=%v\n'
```

Hoặc dùng Redpanda Console: http://localhost:8080.

Tham số của job: `--bootstrap-servers`, `--input-topic`, `--output-topic`, `--group-id`, `--local-ui`.

### Quản lý dependency

Trong `build.gradle.kts` có 2 nhóm:

- `implementation`: Flink core (`flink-streaming-java`, `flink-clients`, `flink-connector-base`...). Cluster đã có sẵn nên **không** đóng vào jar, chỉ dùng để compile và chạy trong IDE.
- `flinkShadowJar`: connector và thư viện ngoài, **được** đóng vào `build/libs/flink-poc-job.jar` bằng `./gradlew shadowJar`.

Thêm connector mới thì khai báo bằng `flinkShadowJar(...)`.

## Debug

### Debug local (khuyên dùng)

Đặt breakpoint (vd. trong `Tokenizer.flatMap`) → chạy **WordCountJob (local)** ở chế độ **Debug** → produce một dòng vào `words-input`. Toàn bộ job chạy trong một JVM nên breakpoint dừng ngay.

Mẹo:
- Để code chạy theo thứ tự dễ theo dõi, đặt `env.setParallelism(1)`.
- Breakpoint trong pipeline nên dùng *Suspend: Thread* để không làm treo heartbeat/checkpoint của các thread khác.
- Nếu debug lâu bị timeout, tăng `heartbeat.timeout` trong `Configuration` của local env.

### Debug qua test

Có thể Debug trực tiếp `WordCountPipelineTest`. Input bounded nên test tự kết thúc, phù hợp khi muốn tái hiện bug.

## Integration test (Flink standalone trên Docker)

```bash
./gradlew integrationTest
```

Script sẽ: build fat-jar → bật Redpanda + JobManager + TaskManager → tạo topic riêng cho lần chạy → submit job → produce 3 dòng → kiểm tra `flink=2 hello=3 redpanda=1` → cancel job, `docker compose down`. Thêm `KEEP_UP=1 ./scripts/integration-test.sh` để giữ cluster lại sau khi test. Nếu port 8081 đang bận (job local đang chạy): `FLINK_UI_PORT=28081 ./gradlew integrationTest`.

Chạy cluster thủ công:

```bash
./gradlew shadowJar
docker compose --profile flink up -d
./scripts/submit-job.sh                  # mặc định words-input → word-count-output
docker compose exec jobmanager flink list
docker compose exec jobmanager flink cancel <JobID>
docker compose --profile flink down
```

`./build/libs` được mount vào `/opt/jobs` trong container, nên sau khi build lại chỉ cần cancel rồi submit lại, không phải restart cluster.

## Remote debug (job trên cluster)

1. Bật cluster kèm override JDWP:

   ```bash
   ./gradlew shadowJar
   docker compose -f docker-compose.yml -f docker-compose.debug.yml --profile flink up -d
   ./scripts/submit-job.sh
   ```

2. Trong IntelliJ chọn run config rồi bấm **Debug**:
   - **Remote Debug TaskManager (5005)**: code của operator (`Tokenizer`, `sum`, serializer, Kafka reader/writer). Hầu hết trường hợp dùng cái này.
   - **Remote Debug JobManager (5006)**: scheduler, checkpoint coordinator, Kafka split enumerator.

   (Tự tạo: *Run → Edit Configurations → + → Remote JVM Debug*, host `localhost`, port 5005.)

3. Đặt breakpoint, produce dữ liệu vào `words-input` → breakpoint dừng trên TaskManager.

Lưu ý:
- Source code trong IDE phải **khớp** với jar đã submit. Build lại thì phải cancel và submit lại.
- `main()` chạy ở **client** (`flink run` trong container jobmanager), không phải trên TM. Muốn debug `main()` thì dùng debug local.
- Override đang để `suspend=n`. Muốn JVM đợi debugger attach mới khởi động thì đổi thành `suspend=y`.
- Dừng lâu ở breakpoint có thể khiến JM coi TM đã chết (heartbeat timeout, mặc định 50s). Nếu cần, thêm `heartbeat.timeout: 300000` vào `FLINK_PROPERTIES`.
- Chỉ bật JDWP trong môi trường dev. Không mở cổng này ra ngoài.

## Checkpoint (RustFS / S3)

Cluster Docker lưu checkpoint và savepoint vào bucket `flink` trên RustFS (`rustfs-init` tự tạo bucket):

```
s3://flink/checkpoints/<job-id>/chk-N    # checkpoint tự động, giữ 3 cái gần nhất
s3://flink/savepoints/savepoint-...      # savepoint tạo thủ công (stop / nâng cấp job)
```

### Phân chia: config ở đâu

| Ở đâu | Cái gì | Lý do |
|---|---|---|
| Cluster config (`FLINK_PROPERTIES` trong `docker-compose.yml`) | interval, storage, state backend, retention, restart strategy, S3 | Là việc vận hành: đổi được không cần build lại jar. Config đặt trong code sẽ **ghi đè** config cluster, nên job không gọi `enableCheckpointing()` |
| Code | `uid()` của từng operator, `setMaxParallelism(128)` | Là "hợp đồng" với state đã lưu: đổi thì savepoint cũ không restore được |
| Local (`--local-ui`) | `FlinkConfig.localConfiguration()`: checkpoint 10s ra `build/checkpoints`, hashmap backend | Chạy trong IntelliJ không cần S3 |

### Các option đang dùng

| Option | Giá trị | Ghi chú |
|---|---|---|
| `state.backend.type` | `rocksdb` | State nằm trên disk, không bị giới hạn bởi heap. `hashmap` nhanh hơn nếu state nhỏ |
| `execution.checkpointing.incremental` | `true` | Chỉ upload file SST mới → checkpoint nhỏ, nhanh với state lớn |
| `execution.checkpointing.interval` / `min-pause` | `10s` / `5s` | Min-pause bảo đảm job có thời gian xử lý giữa 2 checkpoint. Production thường 30s–5min, cân bằng giữa thời gian replay khi recover và overhead |
| `execution.checkpointing.timeout` | `5min` | Checkpoint quá thời gian này bị huỷ |
| `execution.checkpointing.tolerable-failed-checkpoints` | `3` | Cho phép vài checkpoint lỗi (S3 chập chờn) trước khi fail job |
| `execution.checkpointing.max-concurrent-checkpoints` | `1` | |
| `execution.checkpointing.num-retained` | `3` | Giữ vài checkpoint, phòng khi cái mới nhất bị hỏng |
| `execution.checkpointing.externalized-checkpoint-retention` | `RETAIN_ON_CANCELLATION` | Cancel job vẫn giữ checkpoint để restore |
| `execution.checkpointing.unaligned.enabled` + `aligned-checkpoint-timeout` | `true` / `30s` | Bắt đầu bằng aligned, nếu barrier bị kẹt quá 30s do backpressure thì chuyển sang unaligned → checkpoint vẫn hoàn thành |
| `restart-strategy.type` | `exponential-delay` | Restart với backoff tăng dần |
| `pipeline.auto-generate-uids` | `false` | Từ chối job có operator thiếu `uid()` (test `submitsWithAutoGeneratedUidsDisabled` bắt lỗi này sớm) |
| `s3.endpoint`, `s3.path.style.access` | `http://rustfs:9000`, `true` | RustFS chỉ hỗ trợ path-style khi không cấu hình domain |

Filesystem S3: dùng plugin `flink-s3-fs-presto` (bật qua `ENABLE_BUILT_IN_PLUGINS`), là plugin Flink khuyên dùng cho checkpoint. `flink-s3-fs-hadoop` chỉ cần khi dùng FileSink ghi ra S3. Image 2.3 cũng có `flink-s3-fs-native` (AWS SDK v2), nhưng plugin này còn mới.

### Thao tác

```bash
./gradlew shadowJar
docker compose --profile flink up -d
./scripts/submit-job.sh

# Xem checkpoint: Web UI > Job > Checkpoints, hoặc
curl -s localhost:8081/jobs/<JobID>/checkpoints | jq '.counts, .latest.completed.external_path'

# Nâng cấp job: stop kèm savepoint → build lại → submit từ savepoint
docker compose exec jobmanager flink stop <JobID>          # in ra s3://flink/savepoints/savepoint-...
./gradlew shadowJar
RESTORE_FROM=s3://flink/savepoints/savepoint-... ./scripts/submit-job.sh

# Job crash/bị cancel: restore từ checkpoint còn giữ
RESTORE_FROM=s3://flink/checkpoints/<JobID>/chk-N ./scripts/submit-job.sh
```

Xem file trong bucket qua RustFS Console: http://localhost:9001.

Bucket lưu trên volume `rustfs-data`: `down` vẫn giữ checkpoint, `down -v` xoá hết.

### Khi lên production

- **HA cho JobManager** (`high-availability.type: kubernetes`, `high-availability.storageDir: s3://...`). Nếu không có HA, JM chết thì job không tự recover từ checkpoint.
- **Credentials**: không để access key trong config. Dùng IAM role / IRSA, hoặc secret mount vào env var.
- **Sink EXACTLY_ONCE**: hiện tại sink là `AT_LEAST_ONCE`, nên restore sẽ ghi lại một số bản ghi trùng. Muốn exactly-once end-to-end thì đổi sang `DeliveryGuarantee.EXACTLY_ONCE` kèm `setTransactionalIdPrefix(...)`. Consumer đọc với `isolation.level=read_committed`, và output chỉ hiện ra sau mỗi checkpoint. Xem thêm Known issues.
- **S3 lớn**: bật `s3.entropy.key` để tránh hot prefix, và cân nhắc `execution.checkpointing.file-merging.enabled` để giảm số file nhỏ.
- **Local recovery** (`execution.state-recovery.from-local: true`): recover nhanh hơn nếu TM giữ được disk local.
- Không để lifecycle rule tự xoá trong `checkpoints/`. Flink tự dọn theo `num-retained`.

## Known issues

- **NPE `FindCoordinatorRequestData.write ... "this.key" is null` trong Kafka producer**: lỗi của kafka-clients 4.2.0. Producer idempotent (mặc định) nhận `COORDINATOR_NOT_AVAILABLE` cho `InitProducerId` (vd. Redpanda vừa khởi động) sẽ gửi `FindCoordinator` với key null, lỗi lặp mãi và sink bị treo. Đã xử lý trong `KafkaConfig.sinkProducerProperties()`: tắt idempotence cho sink AT_LEAST_ONCE (vốn chấp nhận duplicate) và để `max.in.flight.requests.per.connection=1` để giữ thứ tự. Nếu sau này đổi sang `EXACTLY_ONCE` thì bỏ config này (transactional producer có `transactional.id` nên không gặp lỗi).
- Redpanda trong compose không có volume: `docker compose down` sẽ xoá toàn bộ topic/dữ liệu.

## Dọn dẹp

```bash
docker compose --profile flink down -v   # -v xoá cả checkpoint trong RustFS
rm -rf build/checkpoints                 # checkpoint của job local
```
