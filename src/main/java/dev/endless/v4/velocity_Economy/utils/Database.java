package dev.endless.v4.velocity_Economy.utils;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

public class Database {

    private static HikariDataSource dataSource;
    private final Logger logger;

    public Database(Logger logger) {
        this.logger = logger;
    }

    public void connect(String host, int port, String database, String user, String password) {
        try {
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl("jdbc:mysql://" + host + ":" + port + "/" + database + "?useSSL=false&allowPublicKeyRetrieval=true");
            config.setUsername(user);
            config.setPassword(password);

            config.setMaximumPoolSize(10);
            config.setMinimumIdle(2);
            config.setConnectionTimeout(10000);
            config.setMaxLifetime(1800000);

            try {
                Class.forName("dev.endless.v4.libs.mysql.cj.jdbc.Driver");
                config.setDriverClassName("dev.endless.v4.libs.mysql.cj.jdbc.Driver");
            } catch (ClassNotFoundException e) {
                config.setDriverClassName("com.mysql.cj.jdbc.Driver");
            }

            dataSource = new HikariDataSource(config);
            logger.info("Successfully connected to the Economy Database.");

            createTables();
        } catch (Exception e) {
            logger.error("FAILED to initialize database connection!", e);
        }
    }

    public static Connection getConnection() throws SQLException {
        if (dataSource == null) {
            throw new SQLException("DataSource is null! The database  failed to connect.");
        }
        return dataSource.getConnection();
    }

    public void closePool() {
        if  (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
            logger.info("Database connection poll closed.");
        }
    }

    public void createTables() {
        try (Connection conn = getConnection();
             Statement statement = conn.createStatement()) {
            statement.executeUpdate("CREATE TABLE IF NOT EXISTS economy (" +
                    "uuid VARCHAR(36) PRIMARY KEY, " +
                    "bits DOUBLE DEFAULT 0, " +
                    "orbs DOUBLE DEFAULT 0, " +
                    "last_reward DATE DEFAULT NULL, " +
                    "reward_streak INT(11) DEFAULT 0" +
                    ")");

            statement.executeUpdate("CREATE TABLE IF NOT EXISTS logs (" +
                    "id INT AUTO_INCREMENT PRIMARY KEY, " +
                    "executor VARCHAR(36), " +
                    "target VARCHAR(36), " +
                    "type VARCHAR(20), " +
                    "currency VARCHAR(16), " +
                    "amount DOUBLE, " +
                    "old_balance DOUBLE, " +
                    "date TIMESTAMP" +
                    ")");
        } catch (SQLException e) {
            logger.error("Failed to create database tables!", e);
        }
    }

}
