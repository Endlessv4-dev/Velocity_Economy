package dev.endless.v4.velocity_Economy.listeners;

import com.google.common.io.ByteArrayDataInput;
import com.google.common.io.ByteArrayDataOutput;
import com.google.common.io.ByteStreams;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.connection.PluginMessageEvent;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.ServerConnection;
import com.velocitypowered.api.proxy.messages.ChannelMessageSource;
import dev.endless.v4.velocity_Economy.Main;
import dev.endless.v4.velocity_Economy.utils.Database;
import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

public class EconomyMessageListener {

    private final ProxyServer proxy;
    private final Logger logger;
    private final List<String> allowedCurrencies = Arrays.asList("bits", "orbs");

    public EconomyMessageListener(ProxyServer proxy, Logger logger) {
        this.proxy = proxy;
        this.logger = logger;
    }

    private boolean isValidCurrency(String currency) {
        return allowedCurrencies.contains(currency.toLowerCase());
    }

    @Subscribe
    public void onPluginMessage(PluginMessageEvent event) {

        if (!(event.getSource() instanceof ServerConnection))  return;

        if (!event.getIdentifier().equals(Main.ECONOMY_CHANNEL)) return;

        ByteArrayDataInput in = ByteStreams.newDataInput(event.getData());

        try {
            String subChannel = in.readUTF();

            if (subChannel.equals("GET_BALANCE")) {
                String uuidStr = in.readUTF();
                String currency = in.readUTF();
                boolean shouldNotify = in.readBoolean();

                if (!isValidCurrency(currency)) return;

                proxy.getScheduler().buildTask(Main.getInstance(), () -> {
                    try (Connection conn = Database.getConnection()) {
                        ensureUserExists(conn, uuidStr);
                        double balance = getBalance(conn, UUID.fromString(uuidStr), currency);
                        sendUpdateToPaper(event.getSource(), uuidStr, currency, balance, shouldNotify);
                    } catch (SQLException e) {
                        logger.error("Database error in GET_BALANCE", e);
                    }
                }).schedule();
            }
            else if (subChannel.equals("MODIFY_BALANCE")) {
                String executor = in.readUTF();
                UUID targetUUID = UUID.fromString(in.readUTF());
                String currency = in.readUTF();
                String action = in.readUTF();
                double amount = in.readDouble();
                if (!isValidCurrency(currency)) return;

                proxy.getScheduler().buildTask(Main.getInstance(), () -> {
                    processTransaction(executor, targetUUID, currency, action, amount, event.getSource());
                }).schedule();
            }
            else if (subChannel.equals("TRANSFER_BALANCE")) {
                String senderUUID = in.readUTF();
                String targetUUID = in.readUTF();
                String currency = in.readUTF();
                double amount = in.readDouble();
                if (!isValidCurrency(currency)) return;

                processTransfer(senderUUID, targetUUID, currency, amount, event.getSource());
            }
            else if (subChannel.equals("GET_REWARD_INFO")) {
                UUID uuid = UUID.fromString(in.readUTF());

                proxy.getScheduler().buildTask(Main.getInstance(), () -> {
                    try (Connection conn = Database.getConnection())  {
                        ensureUserExists(conn, uuid.toString());

                        try (PreparedStatement ps = conn.prepareStatement(
                                 "SELECT last_reward, reward_streak FROM economy WHERE uuid = ?")) {
                            ps.setString(1, uuid.toString());
                            try (ResultSet rs = ps.executeQuery()) {
                                String lastReward = "none";
                                int streak = 0;

                                if (rs.next()) {
                                    Date date = rs.getDate("last_reward");
                                    if (date != null) lastReward = date.toString();
                                    streak = rs.getInt("reward_streak");
                                }

                                ByteArrayDataOutput out = ByteStreams.newDataOutput();
                                out.writeUTF("REWARD_INFO_RESPONSE");
                                out.writeUTF(uuid.toString());
                                out.writeUTF(lastReward);
                                out.writeInt(streak);

                                ((ServerConnection) event.getSource()).sendPluginMessage(Main.ECONOMY_CHANNEL, out.toByteArray());
                            }
                        }
                    } catch (SQLException e) {
                        e.printStackTrace();
                    }
                }).schedule();
            }
            else if (subChannel.equals("UPDATE_REWARD_DATA")) {
                String uuid = in.readUTF();
                String dateStr = in.readUTF();
                int streak = in.readInt();

                proxy.getScheduler().buildTask(Main.getInstance(), () -> {
                    try (PreparedStatement ps = Database.getConnection().prepareStatement(
                            "UPDATE economy SET last_reward = ?, reward_streak = ? WHERE uuid = ?")) {
                        ps.setDate(1, Date.valueOf(dateStr));
                        ps.setInt(2, streak);
                        ps.setString(3, uuid);
                        ps.executeUpdate();
                    } catch (SQLException e) {
                        e.printStackTrace();
                    }
                }).schedule();
            }
            else if (subChannel.equals("REQUEST_LOGS")) {
                String requesterUUID = in.readUTF();

                proxy.getScheduler().buildTask(Main.getInstance(), () -> {
                    String sql = "SELECT id, executor, target, type, currency, amount, date FROM logs ORDER BY id DESC LIMIT 50";

                    try (PreparedStatement ps = Database.getConnection().prepareStatement(sql)) {
                        try (ResultSet rs = ps.executeQuery()) {
                            ByteArrayDataOutput out = ByteStreams.newDataOutput();
                            out.writeUTF("LOGS_RESPONSE");
                            out.writeUTF(requesterUUID);

                            List<Object[]> rows = new ArrayList<>();
                            while (rs.next()) {
                                rows.add(new Object[]{
                                        rs.getInt("id"),
                                        rs.getString("executor"),
                                        rs.getString("target"),
                                        rs.getString("type"),
                                        rs.getString("currency"),
                                        rs.getDouble("amount"),
                                        rs.getTimestamp("date").getTime()
                                });
                            }

                            out.writeInt(rows.size());

                            for (Object[] row : rows) {
                                out.writeInt((Integer) row[0]);
                                out.writeUTF((String) row[1]);
                                out.writeUTF((String) row[2]);
                                out.writeUTF((String) row[3]);
                                out.writeUTF((String) row[4]);
                                out.writeDouble((Double) row[5]);
                                out.writeLong((Long) row[6]);
                            }

                            ((ServerConnection) event.getSource()).sendPluginMessage(Main.ECONOMY_CHANNEL, out.toByteArray());
                        }
                    } catch (SQLException e) {
                        e.printStackTrace();
                    }
                }).schedule();
            }
        } catch (Exception e) {
            logger.error("Error reading plugin message from Paper.");
        }
    }

    private void processTransfer(String senderUUID, String targetUUID, String currency, double amount, ChannelMessageSource source) {
        proxy.getScheduler().buildTask(Main.getInstance(), () ->  {
            try (Connection conn = Database.getConnection()) {
                conn.setAutoCommit(false);

                try {
                    double currentBalance = 0.0;
                    try (PreparedStatement check = conn.prepareStatement("SELECT " + currency + " FROM economy WHERE uuid = ? FOR UPDATE")) {
                        check.setString(1, senderUUID);
                        try (ResultSet rs = check.executeQuery()) {
                            if (rs.next()) currentBalance = rs.getDouble(currency);
                        }
                    }

                    if (currentBalance < amount) {
                        conn.rollback();
                        return;
                    }

                    String takeSql = "UPDATE economy SET " + currency + " = " + currency + " - ? WHERE uuid = ?";
                    String giveSql = "UPDATE economy SET " + currency + " = " + currency + " + ? WHERE uuid = ?";

                    try (PreparedStatement psTake = conn.prepareStatement(takeSql);
                         PreparedStatement psGive = conn.prepareStatement(giveSql)) {
                        psTake.setDouble(1, amount);
                        psTake.setString(2, senderUUID);
                        psTake.executeUpdate();

                        psGive.setDouble(1, amount);
                        psGive.setString(2, targetUUID);
                        psGive.executeUpdate();
                    }
                    logToDatabase(conn, senderUUID, targetUUID, "send", currency, amount, currentBalance);

                    conn.commit();

                    double newSenderBalance = currentBalance - amount;
                    double newTargetBalance = getBalance(conn, UUID.fromString(targetUUID), currency);

                    logToFile(senderUUID, targetUUID, "send", currency, amount);

                    sendUpdateToPaper(source, senderUUID, currency, newSenderBalance, true);
                    sendUpdateToPaper(source, targetUUID, currency, newTargetBalance, true);
                } catch (SQLException e) {
                    conn.rollback();
                    logger.error("Failed to process transfer, transaction rolled back", e);
                } finally {
                    conn.setAutoCommit(true);
                }
            } catch (SQLException e) {
                logger.error("Database error during transfer", e);
            }
        }).schedule();
    }

    private void processTransaction(String executor, UUID targetUUID, String currency, String action, double amount,  ChannelMessageSource source) {
        try (Connection conn = Database.getConnection()) {
            conn.setAutoCommit(false);

            try {
                double oldBalance = getBalance(conn, targetUUID, currency);
                String sql;
                double insertVal = amount;

                if (action.equalsIgnoreCase("set") || action.equalsIgnoreCase("reset")) {
                    sql = "INSERT INTO economy (uuid, " + currency + ") VALUES (?, ?) ON DUPLICATE KEY UPDATE " + currency + " = ?";
                } else if (action.equalsIgnoreCase("take")) {
                    sql = "INSERT INTO economy (uuid, " + currency + ") VALUES (?, ?) ON DUPLICATE KEY UPDATE " + currency + " = GREATEST(0, " + currency + " - ?)";
                    insertVal = 0;
                } else {
                    sql = "INSERT INTO economy (uuid, " + currency + ") VALUES (?, ?) ON DUPLICATE KEY UPDATE " + currency + " = " + currency + " + ?";
                }

                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setString(1, targetUUID.toString());
                    ps.setDouble(2, insertVal);
                    ps.setDouble(3, amount);
                    ps.executeUpdate();
                }
                logToDatabase(conn, executor, targetUUID.toString(), action, currency, amount, oldBalance);
                conn.commit();

                double newBalance = getBalance(conn, targetUUID, currency);
                logToFile(executor, targetUUID.toString(), action, currency, amount);
                sendUpdateToPaper(source, targetUUID.toString(), currency, newBalance, true);
            } catch (SQLException e) {
                conn.rollback();
                logger.error("Failed to process SQL transaction on Velocity!", e);
            } finally {
                conn.setAutoCommit(true);
            }
        } catch (SQLException e) {
            logger.error("Database error during transaction", e);
        }
    }

    private double getBalance(Connection conn, UUID uuid, String currency) throws SQLException {
        String sql = "SELECT " + currency + " FROM economy WHERE uuid = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql))  {
            ps.setString(1, uuid.toString());
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getDouble(currency);
            }
        }
        return 0.0;
    }

    private void logToDatabase(Connection conn, String ex, String target, String type, String curr, double amt, double oldBal) throws SQLException {
        String sql = "INSERT INTO logs (executor, target, type, currency, amount, old_balance, date) VALUES (?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, ex);
            ps.setString(2, target);
            ps.setString(3, type);
            ps.setString(4, curr);
            ps.setDouble(5, amt);
            ps.setDouble(6, oldBal);
            ps.setTimestamp(7, Timestamp.valueOf(LocalDateTime.now()));
            ps.executeUpdate();
        }
    }

    private synchronized void logToFile(String ex, String target, String type, String curr, double amt) {
        File logFile = new File("plugins/chunkverseEconomy/transactions.log");
        String logLine = String.format("[%s] EXECUTOR: %s | TARGET: %s | TYPE: %s | CURRENCY: %s | AMOUNT %.2f%n",
                LocalDateTime.now(), ex, target, type, curr, amt);
        try {
            if (!logFile.exists()) {
                logFile.getParentFile().mkdirs();
                logFile.createNewFile();
            }
            Files.write(logFile.toPath(), logLine.getBytes(), StandardOpenOption.APPEND);
        } catch (IOException e) {
            logger.error("Velocity could not write to transactions.log", e);
        }
    }

    private void ensureUserExists(Connection conn, String uuid) throws SQLException {
        String sql = "INSERT IGNORE INTO economy (uuid) VALUES (?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, uuid);
            ps.executeUpdate();
        }
    }

    private void sendUpdateToPaper(ChannelMessageSource source, String uuid, String currency, double balance, boolean notify) {
        if (source instanceof ServerConnection server) {
            ByteArrayDataOutput out = ByteStreams.newDataOutput();
            out.writeUTF("UPDATE_CACHE");
            out.writeUTF(uuid);
            out.writeUTF(currency);
            out.writeDouble(balance);
            out.writeBoolean(notify);
            server.sendPluginMessage(Main.ECONOMY_CHANNEL, out.toByteArray());
        }
    }
}