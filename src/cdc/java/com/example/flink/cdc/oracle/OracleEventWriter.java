package com.example.flink.cdc.oracle;

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.StringData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Ghi {@link DataChangeEvent} vào Oracle.
 *
 * <ul>
 *   <li>Buffer theo bảng, gộp theo primary key (bản cuối cùng thắng): INSERT/UPDATE -> MERGE,
 *       DELETE -> DELETE theo khoá. UPDATE đổi khoá = DELETE khoá cũ + MERGE khoá mới.
 *   <li>Flush (executeBatch + commit) khi đủ {@code batchSize}, quá {@code flushInterval}, khi
 *       checkpoint, và khi framework gửi FlushEvent trước mỗi schema change.
 *   <li>At-least-once: replay sau failover ghi lại cùng giá trị theo khoá nên idempotent.
 * </ul>
 */
class OracleEventWriter implements SinkWriter<Event> {

    private static final Logger LOG = LoggerFactory.getLogger(OracleEventWriter.class);

    private final OracleSinkConfig config;
    private final Map<TableId, TableState> tables = new HashMap<>();
    private Connection connection;
    private int buffered;
    private long lastFlush = System.currentTimeMillis();

    OracleEventWriter(OracleSinkConfig config) {
        this.config = config;
    }

    @Override
    public void write(Event event, Context context) throws IOException {
        if (event instanceof SchemaChangeEvent change) {
            applySchemaToCache(change);
        } else if (event instanceof DataChangeEvent change) {
            buffer(change);
        }
        if (buffered >= config.batchSize()
                || System.currentTimeMillis() - lastFlush >= config.flushInterval().toMillis()) {
            flush(false);
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
        if (buffered == 0) {
            lastFlush = System.currentTimeMillis();
            return;
        }
        SQLException last = null;
        for (int attempt = 0; attempt <= config.maxRetries(); attempt++) {
            try {
                writeBuffers();
                tables.values().forEach(TableState::clearBuffer);
                buffered = 0;
                lastFlush = System.currentTimeMillis();
                return;
            } catch (SQLException e) {
                last = e;
                LOG.warn("Flush to Oracle failed (attempt {}/{}): {}", attempt + 1, config.maxRetries() + 1, e.getMessage());
                closeConnection();
                sleep(1000L * (attempt + 1));
            }
        }
        throw new IOException("Failed to flush to Oracle after " + (config.maxRetries() + 1) + " attempts", last);
    }

    @Override
    public void close() {
        closeConnection();
    }

    // ---- schema ----

    /** Writer nhận cùng chuỗi schema event với MetadataApplier (sau khi đã áp dụng ở đích). */
    private void applySchemaToCache(SchemaChangeEvent change) throws IOException {
        TableId id = change.tableId();
        // FlushEvent của framework đảm bảo buffer đã trống trước schema change; flush lại cho chắc.
        flush(false);
        if (change instanceof CreateTableEvent create) {
            tables.put(id, new TableState(create.getSchema()));
            return;
        }
        TableState state = tables.get(id);
        if (state == null) {
            return; // vd. DropTableEvent cho bảng writer chưa từng thấy
        }
        switch (change.getType()) {
            case DROP_TABLE -> tables.remove(id);
            case TRUNCATE_TABLE, ALTER_TABLE_COMMENT -> { }
            default -> tables.put(id, new TableState(SchemaUtils.applySchemaChangeEvent(state.schema, change)));
        }
    }

    // ---- data ----

    private void buffer(DataChangeEvent change) {
        TableState state = tables.get(change.tableId());
        if (state == null) {
            throw new IllegalStateException("No schema for " + change.tableId() + " (missing CreateTableEvent)");
        }
        OperationType op = change.op();
        if (op == OperationType.DELETE) {
            state.put(state.key(change.before()), null);
        } else {
            Object[] row = state.row(change.after());
            List<Object> key = state.key(change.after());
            if (op == OperationType.UPDATE && change.before() != null) {
                List<Object> oldKey = state.key(change.before());
                if (!oldKey.equals(key)) {
                    state.put(oldKey, null); // đổi primary key
                }
            }
            state.put(key, row);
        }
        buffered++;
    }

    private void writeBuffers() throws SQLException {
        Connection conn = connection();
        try {
            for (Map.Entry<TableId, TableState> e : tables.entrySet()) {
                TableState state = e.getValue();
                if (state.pending.isEmpty()) {
                    continue;
                }
                String table = OracleSql.table(e.getKey(), config.targetSchema());
                try (PreparedStatement merge = conn.prepareStatement(
                             OracleSql.merge(table, state.schema.getColumnNames(), state.schema.primaryKeys()));
                     PreparedStatement delete = conn.prepareStatement(
                             OracleSql.deleteByKey(table, state.schema.primaryKeys()))) {
                    int merges = 0;
                    int deletes = 0;
                    for (Map.Entry<List<Object>, Object[]> row : state.pending.entrySet()) {
                        if (row.getValue() == null) {
                            state.bindKey(delete, row.getKey());
                            delete.addBatch();
                            deletes++;
                        } else {
                            state.bindRow(merge, row.getValue());
                            merge.addBatch();
                            merges++;
                        }
                    }
                    if (deletes > 0) {
                        delete.executeBatch();
                    }
                    if (merges > 0) {
                        merge.executeBatch();
                    }
                    LOG.debug("Flushed {}: {} upserts, {} deletes", table, merges, deletes);
                }
            }
            conn.commit();
        } catch (SQLException e) {
            try {
                conn.rollback();
            } catch (SQLException ignored) {
                // connection có thể đã hỏng, sẽ mở lại
            }
            throw e;
        }
    }

    private Connection connection() throws SQLException {
        if (connection == null || connection.isClosed() || !connection.isValid(5)) {
            closeConnection();
            connection = OracleConnections.open(config);
            connection.setAutoCommit(false);
        }
        return connection;
    }

    private void closeConnection() {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // bỏ qua
            }
            connection = null;
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Schema hiện tại + buffer (khoá -> dòng; null = xoá) của 1 bảng. */
    private static final class TableState {
        final Schema schema;
        final List<RecordData.FieldGetter> getters;
        final int[] keyIndexes;
        final Map<List<Object>, Object[]> pending = new LinkedHashMap<>();

        TableState(Schema schema) {
            this.schema = schema;
            this.getters = SchemaUtils.createFieldGetters(schema);
            List<String> names = schema.getColumnNames();
            this.keyIndexes = schema.primaryKeys().stream().mapToInt(names::indexOf).toArray();
        }

        void put(List<Object> key, Object[] row) {
            pending.remove(key); // giữ thứ tự theo lần ghi cuối
            pending.put(key, row);
        }

        void clearBuffer() {
            pending.clear();
        }

        Object[] row(RecordData record) {
            Object[] row = new Object[getters.size()];
            for (int i = 0; i < row.length; i++) {
                row[i] = toJdbc(getters.get(i).getFieldOrNull(record), schema.getColumns().get(i));
            }
            return row;
        }

        List<Object> key(RecordData record) {
            List<Object> key = new ArrayList<>(keyIndexes.length);
            for (int i : keyIndexes) {
                key.add(toJdbc(getters.get(i).getFieldOrNull(record), schema.getColumns().get(i)));
            }
            return key;
        }

        void bindRow(PreparedStatement ps, Object[] row) throws SQLException {
            for (int i = 0; i < row.length; i++) {
                bind(ps, i + 1, row[i], schema.getColumns().get(i));
            }
        }

        void bindKey(PreparedStatement ps, List<Object> key) throws SQLException {
            for (int i = 0; i < keyIndexes.length; i++) {
                bind(ps, i + 1, key.get(i), schema.getColumns().get(keyIndexes[i]));
            }
        }

        private static void bind(PreparedStatement ps, int index, Object value, Column column) throws SQLException {
            if (value == null) {
                ps.setNull(index, OracleTypes.sqlType(column.getType()));
            } else {
                ps.setObject(index, value);
            }
        }

        /** Đổi dữ liệu nội bộ của Flink CDC sang kiểu JDBC. Giá trị phải có equals() đúng (dùng làm khoá). */
        private static Object toJdbc(Object value, Column column) {
            if (value == null) {
                return null;
            }
            return switch (value) {
                case StringData s -> s.toString();
                case DecimalData d -> d.toBigDecimal();
                case Boolean b -> b ? 1 : 0;
                case DateData d -> java.sql.Date.valueOf(d.toLocalDate());
                case TimeData t -> t.toLocalTime().toString();
                case TimestampData t -> t.toTimestamp();
                case LocalZonedTimestampData t -> Timestamp.from(t.toInstant());
                case ZonedTimestampData t -> t.toTimestamp();
                case byte[] b -> b;
                case Number n -> n;
                default -> value.toString(); // ARRAY / MAP / ROW / VARIANT -> CLOB
            };
        }
    }
}
