package com.example.flink.cdc.oracle;

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.AlterTableCommentEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.RenameColumnEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.exceptions.UnsupportedSchemaChangeEventException;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Áp dụng schema change lên Oracle đích bằng DDL. Chạy trong JobManager (SchemaRegistry), sau khi
 * sink writer đã flush hết dữ liệu của schema cũ.
 *
 * <p>Idempotent: sau failover, SchemaRegistry có thể gửi lại event đã áp dụng. Các lỗi ORA cho biết
 * "đã ở trạng thái đích" (bảng/cột đã tồn tại, đã bị xoá, đã đổi tên) được bỏ qua kèm log WARN.
 */
public class OracleMetadataApplier implements MetadataApplier {

    private static final Logger LOG = LoggerFactory.getLogger(OracleMetadataApplier.class);

    /** ORA-00955 tên đã dùng, ORA-01430 cột đã tồn tại, ORA-00904 cột không tồn tại, ORA-00942 bảng không tồn tại, ORA-00957 trùng tên cột. */
    private static final Set<Integer> ALREADY_APPLIED_ERRORS = Set.of(955, 1430, 904, 942, 957);

    private final OracleSinkConfig config;
    private Set<SchemaChangeEventType> enabledTypes = EnumSet.allOf(SchemaChangeEventType.class);

    public OracleMetadataApplier(OracleSinkConfig config) {
        this.config = config;
    }

    @Override
    public MetadataApplier setAcceptedSchemaEvolutionTypes(Set<SchemaChangeEventType> types) {
        this.enabledTypes = EnumSet.copyOf(types);
        return this;
    }

    @Override
    public boolean acceptsSchemaEvolutionType(SchemaChangeEventType type) {
        return enabledTypes.contains(type);
    }

    @Override
    public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
        return EnumSet.allOf(SchemaChangeEventType.class);
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws SchemaEvolveException {
        List<String> ddl = toDdl(event);
        try (Connection connection = OracleConnections.open(config);
             Statement statement = connection.createStatement()) {
            for (String sql : ddl) {
                execute(statement, sql, event);
            }
        } catch (SQLException e) {
            throw new SchemaEvolveException(event, "Failed to apply schema change on Oracle", e);
        }
    }

    private void execute(Statement statement, String sql, SchemaChangeEvent event) throws SQLException {
        try {
            LOG.info("Applying {} on Oracle: {}", event.getType(), sql);
            statement.execute(sql); // DDL tự commit
        } catch (SQLException e) {
            if (ALREADY_APPLIED_ERRORS.contains(e.getErrorCode())) {
                LOG.warn("Skip (already applied?) ORA-{}: {} -- {}", e.getErrorCode(), sql, e.getMessage().trim());
                return;
            }
            throw e;
        }
    }

    private List<String> toDdl(SchemaChangeEvent event) throws SchemaEvolveException {
        String table = OracleSql.table(event.tableId(), config.targetSchema());
        List<String> ddl = new ArrayList<>();
        if (event instanceof CreateTableEvent e) {
            if (e.getSchema().primaryKeys().isEmpty()) {
                throw new SchemaEvolveException(event,
                        "Table " + event.tableId() + " has no primary key: Oracle sink needs one for upsert/delete", null);
            }
            ddl.add(OracleSql.createTable(table, event.tableId().getTableName(), e.getSchema()));
            for (Column c : e.getSchema().getColumns()) {
                if (c.getComment() != null && !c.getComment().isEmpty()) {
                    ddl.add(OracleSql.commentOnColumn(table, c.getName(), c.getComment()));
                }
            }
        } else if (event instanceof AddColumnEvent e) {
            // Oracle không hỗ trợ vị trí cột (FIRST/AFTER): luôn thêm vào cuối, writer ghi theo tên cột.
            for (AddColumnEvent.ColumnWithPosition c : e.getAddedColumns()) {
                ddl.add("ALTER TABLE " + table + " ADD (" + OracleSql.columnDefinition(c.getAddColumn(), false) + ")");
            }
        } else if (event instanceof AlterColumnTypeEvent e) {
            for (Map.Entry<String, org.apache.flink.cdc.common.types.DataType> m : e.getTypeMapping().entrySet()) {
                ddl.add("ALTER TABLE " + table + " MODIFY (" + OracleSql.quote(m.getKey()) + " "
                        + OracleTypes.columnType(m.getValue()) + ")");
            }
        } else if (event instanceof DropColumnEvent e) {
            for (String c : e.getDroppedColumnNames()) {
                ddl.add("ALTER TABLE " + table + " DROP (" + OracleSql.quote(c) + ")");
            }
        } else if (event instanceof RenameColumnEvent e) {
            e.getNameMapping().forEach((from, to) -> ddl.add("ALTER TABLE " + table + " RENAME COLUMN "
                    + OracleSql.quote(from) + " TO " + OracleSql.quote(to)));
        } else if (event instanceof TruncateTableEvent) {
            ddl.add("TRUNCATE TABLE " + table);
        } else if (event instanceof DropTableEvent) {
            ddl.add("DROP TABLE " + table + " PURGE");
        } else if (event instanceof AlterTableCommentEvent e) {
            ddl.add(OracleSql.commentOnTable(table, e.getComment()));
        } else {
            throw new UnsupportedSchemaChangeEventException(event);
        }
        return ddl;
    }
}
