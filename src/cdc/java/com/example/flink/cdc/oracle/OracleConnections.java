package com.example.flink.cdc.oracle;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Properties;

/**
 * Mở kết nối JDBC tới Oracle.
 *
 * <p>Gọi thẳng {@link Driver} thay vì {@code DriverManager}: driver nằm trong jar connector (user-code
 * classloader của Flink), DriverManager có thể không thấy nó khi chạy trong JobManager coordinator.
 */
final class OracleConnections {

    private OracleConnections() {
    }

    static Connection open(OracleSinkConfig config) throws SQLException {
        Driver driver;
        try {
            driver = (Driver) Class.forName("oracle.jdbc.OracleDriver", true,
                    OracleConnections.class.getClassLoader()).getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException e) {
            throw new SQLException("Oracle JDBC driver not found on classpath", e);
        }
        Properties props = new Properties();
        props.setProperty("user", config.username());
        props.setProperty("password", config.password());
        Connection connection = driver.connect(config.url(), props);
        if (connection == null) {
            throw new SQLException("Oracle driver does not accept url: " + config.url());
        }
        return connection;
    }
}
