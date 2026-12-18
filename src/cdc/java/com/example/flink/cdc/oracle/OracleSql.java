package com.example.flink.cdc.oracle;

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Sinh câu SQL/DDL cho Oracle. Mọi định danh đều đặt trong dấu nháy kép, giữ nguyên chữ hoa/thường
 * như ở nguồn (Oracle lưu tên không quote dạng chữ HOA, nên bảng nguồn tạo bình thường vẫn khớp).
 */
final class OracleSql {

    private OracleSql() {
    }

    static String quote(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }

    /** Tên bảng đích: {@code "SCHEMA"."TABLE"}. */
    static String table(TableId tableId, String targetSchema) {
        String schema = targetSchema != null ? targetSchema : tableId.getSchemaName();
        return schema == null
                ? quote(tableId.getTableName())
                : quote(schema) + "." + quote(tableId.getTableName());
    }

    static String createTable(String table, String tableName, Schema schema) {
        String columns = schema.getColumns().stream()
                .map(c -> "  " + columnDefinition(c, true))
                .collect(Collectors.joining(",\n"));
        String pk = schema.primaryKeys().isEmpty() ? "" : ",\n  CONSTRAINT " + quote(pkName(tableName))
                + " PRIMARY KEY (" + quoteAll(schema.primaryKeys()) + ")";
        return "CREATE TABLE " + table + " (\n" + columns + pk + "\n)";
    }

    /** @param withNotNull false khi ADD COLUMN: bảng đã có dữ liệu thì NOT NULL không có default sẽ lỗi. */
    static String columnDefinition(Column column, boolean withNotNull) {
        String def = quote(column.getName()) + " " + OracleTypes.columnType(column.getType());
        return withNotNull && !column.getType().isNullable() ? def + " NOT NULL" : def;
    }

    static String commentOnTable(String table, String comment) {
        return "COMMENT ON TABLE " + table + " IS '" + (comment == null ? "" : comment.replace("'", "''")) + "'";
    }

    static String commentOnColumn(String table, String column, String comment) {
        return "COMMENT ON COLUMN " + table + "." + quote(column) + " IS '"
                + comment.replace("'", "''") + "'";
    }

    /**
     * Upsert 1 dòng bằng MERGE theo primary key. Bảng chỉ có cột khoá thì không có nhánh UPDATE.
     */
    static String merge(String table, List<String> columns, List<String> keys) {
        String select = columns.stream().map(c -> "? " + quote(c)).collect(Collectors.joining(", "));
        String on = keys.stream().map(k -> "t." + quote(k) + " = s." + quote(k))
                .collect(Collectors.joining(" AND "));
        List<String> nonKeys = columns.stream().filter(c -> !keys.contains(c)).toList();
        String update = nonKeys.isEmpty() ? "" : " WHEN MATCHED THEN UPDATE SET "
                + nonKeys.stream().map(c -> "t." + quote(c) + " = s." + quote(c)).collect(Collectors.joining(", "));
        String insert = " WHEN NOT MATCHED THEN INSERT (" + quoteAll(columns) + ") VALUES ("
                + columns.stream().map(c -> "s." + quote(c)).collect(Collectors.joining(", ")) + ")";
        return "MERGE INTO " + table + " t USING (SELECT " + select + " FROM DUAL) s ON (" + on + ")"
                + update + insert;
    }

    static String deleteByKey(String table, List<String> keys) {
        return "DELETE FROM " + table + " WHERE "
                + keys.stream().map(k -> quote(k) + " = ?").collect(Collectors.joining(" AND "));
    }

    static String quoteAll(List<String> identifiers) {
        return identifiers.stream().map(OracleSql::quote).collect(Collectors.joining(", "));
    }

    /** Tên constraint PK: tối đa 128 ký tự (Oracle 12.2+). */
    private static String pkName(String tableName) {
        String name = "PK_" + tableName;
        return name.length() <= 128 ? name : name.substring(0, 128);
    }
}
