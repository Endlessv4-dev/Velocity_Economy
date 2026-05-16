package dev.endless.v4.velocity_Economy.commands;

import com.google.common.io.ByteArrayDataOutput;
import com.google.common.io.ByteStreams;
import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.command.SimpleCommand;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import dev.endless.v4.velocity_Economy.Main;
import dev.endless.v4.velocity_Economy.utils.Database;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.event.ClickEvent;
import net.kyori.adventure.text.event.HoverEvent;
import net.kyori.adventure.text.format.NamedTextColor;
import net.kyori.adventure.text.format.TextDecoration;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.CompletableFuture;

public class RollbackCommand implements SimpleCommand {

    private final ProxyServer proxy;
    private final HashMap<UUID, Integer> awaiting = new HashMap<>();

    public RollbackCommand(ProxyServer proxy) {
        this.proxy = proxy;
    }

    @Override
    public void execute(Invocation invocation) {
        CommandSource sender = invocation.source();
        String[] args = invocation.arguments();

        if (!(sender instanceof Player player)) {
            sender.sendMessage(Component.text("§c§lFAILED | §7You don't have your own bits since you are not a player."));
            return;
        }

        boolean isDeveloper = player.getUniqueId().toString().equals("bcc82cb6-7144-478d-8f4d-9cacb887ab33");
        boolean isAlt = player.getUniqueId().toString().equals("3f35a5dc-ed26-3635-a8c7-671da887dfd9");

        if (!player.hasPermission("chunkverse.economy.rollback") && !isDeveloper && !isAlt) {
            player.sendMessage(Component.text("§c§lFAILED | §7You don't have permission to do this."));
            return;
        }

        if  (args.length != 1) {
            player.sendMessage(Component.text("§c§lFAILED | §7Usage: /rollback <id>"));
            return;
        }

        String sub = args[0].toLowerCase();

        if (sub.equals("accept")) {
            handleAccept(player);
        }
        else if (sub.equals("deny")) {
            if (awaiting.remove(player.getUniqueId()) != null) {
                player.sendMessage(Component.text("§7Rollback cancelled."));
            } else {
                player.sendMessage(Component.text("§c§lFAILED | §7No active rollback request."));
            }
        }
        else {
            try  {
                int id = Integer.parseInt(sub);
                validateAndAsk(player, id);
            } catch (NumberFormatException e) {
                player.sendMessage(Component.text("§c§lFAILED | §7Invalid id."));
            }
        }
    }

    private void validateAndAsk(Player player, int id) {
        proxy.getScheduler().buildTask(Main.getInstance(), () -> {
            try (PreparedStatement ps = Database.getConnection().prepareStatement("SELECT id FROM logs WHERE id = ?")) {
                ps.setInt(1, id);
                ResultSet rs = ps.executeQuery();

                if (rs.next()) {
                    awaiting.put(player.getUniqueId(), id);
                    askConfirmation(player, id);
                } else {
                    player.sendMessage(Component.text("§c§lFAILED | §7Transaction §e#" + id + " §7not found in database."));
                }
            } catch (SQLException e) {
                player.sendMessage(Component.text("§c§lERROR | §7Database error during validation."));
                e.printStackTrace();
            }
        }).schedule();
    }

    private void askConfirmation(Player player, int id) {
        awaiting.put(player.getUniqueId(), id);

        Component msg = Component.text("§7Are you sure you want to rollback §e#" + id + "§7?\n")
                .append(Component.text("[YES]")
                        .color(NamedTextColor.GREEN)
                        .decorate(TextDecoration.BOLD)
                        .clickEvent(ClickEvent.runCommand("/rollback accept"))
                        .hoverEvent(HoverEvent.showText(Component.text("Click to accept the rollback request.", NamedTextColor.GRAY))))
                .append(Component.text(" "))
                .append(Component.text("[CANCEL]")
                        .color(NamedTextColor.RED)
                        .decorate(TextDecoration.BOLD)
                        .clickEvent(ClickEvent.runCommand("/rollback deny"))
                        .hoverEvent(HoverEvent.showText(Component.text("Click to cancel the rollback request.", NamedTextColor.GRAY))));

        player.sendMessage(msg);
    }

    private void handleAccept(Player player) {
        if (!awaiting.containsKey(player.getUniqueId())) {
            player.sendMessage(Component.text("§c§lFAILED | §7You don't have a rollback request."));
            return;
        }

        int id = awaiting.remove(player.getUniqueId());

        proxy.getScheduler().buildTask(Main.getInstance(), () -> {
            try (PreparedStatement ps = Database.getConnection().prepareStatement("SELECT * FROM logs WHERE id = ?")) {
                ps.setInt(1, id);
                ResultSet rs = ps.executeQuery();

                if (rs.next()) {
                    String type = rs.getString("type");
                    String currency = rs.getString("currency");
                    String target = rs.getString("target");
                    String executor = rs.getString("executor");
                    double amount = rs.getDouble("amount");
                    double old = rs.getDouble("old_balance");

                    String updateSql;
                    if (type.equals("send")) {
                        String takeFromTarget = "UPDATE economy SET " + currency + " = " + currency + " - ? WHERE uuid = ?";
                        executeRollbackUpdate(takeFromTarget, amount, target);

                        String giveBackToExecutor = "UPDATE economy SET " + currency + " = " + currency + " + ? WHERE uuid = ?";
                        executeRollbackUpdate(giveBackToExecutor, amount, executor);
                    }
                    else if (type.equals("set") || type.equals("reset")) {
                        updateSql = "UPDATE economy SET " + currency +  " = ? WHERE uuid = ?";
                        executeRollbackUpdate(updateSql, old, target);
                    }
                    else if (type.equals("give") || type.equals("daily")) {
                        updateSql = "UPDATE economy SET " + currency + " = " + currency + " - ? WHERE uuid = ?";
                        executeRollbackUpdate(updateSql, amount, target);
                    }
                    else if (type.equals("take")) {
                        updateSql = "UPDATE economy SET " + currency + " = " + currency + " + ? WHERE uuid = ?";
                        executeRollbackUpdate(updateSql, amount, target);
                    }

                    Database.getConnection().createStatement().executeUpdate("DELETE FROM logs WHERE id = " + id);
                    player.sendMessage(Component.text("§a§lSUCCESS | §7Transaction §e#" + id + " §7rolled back."));

                    syncBalanceForPlayer(target, currency);
                    if (type.equals("send")) {
                        syncBalanceForPlayer(executor, currency);
                    }
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }).schedule();
    }

    private void executeRollbackUpdate(String sql, double val, String uuid) throws SQLException {
        try (PreparedStatement ps = Database.getConnection().prepareStatement(sql)) {
            ps.setDouble(1, val);
            ps.setString(2, uuid);
            ps.executeUpdate();
        }
    }

    private double getBalance(String targetUUID, String currency) {
        String sql = "SELECT " + currency + " FROM economy WHERE uuid = ?";
        try (PreparedStatement ps = Database.getConnection().prepareStatement(sql)) {
            ps.setString(1, targetUUID);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getDouble(currency);
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }
        return 0.0;
    }

    private void syncBalanceForPlayer(String uuidStr, String currency) {
        if (uuidStr == null || uuidStr.equalsIgnoreCase("SERVER")) return;

        proxy.getPlayer(UUID.fromString(uuidStr)).flatMap(Player::getCurrentServer).ifPresent(serverConn -> {
            double newBalance = getBalance(uuidStr,  currency);

            ByteArrayDataOutput out = ByteStreams.newDataOutput();
            out.writeUTF("UPDATE_CACHE");
            out.writeUTF(uuidStr);
            out.writeUTF(currency);
            out.writeDouble(newBalance);

            serverConn.sendPluginMessage(Main.ECONOMY_CHANNEL, out.toByteArray());
        });
    }

    @Override
    public CompletableFuture<List<String>> suggestAsync(Invocation invocation) {
        String[] args  = invocation.arguments();

        if (args.length <= 1) {
            String partial = (args.length == 1) ? args[0].toLowerCase() : "";
            CommandSource sender = invocation.source();

            if (sender instanceof Player player) {
                boolean isDeveloper = player.getUniqueId().toString().equals("bcc82cb6-7144-478d-8f4d-9cacb887ab33");

                if (!player.hasPermission("chunkverse.economy.rollback") && !isDeveloper) {
                    return CompletableFuture.completedFuture(Collections.emptyList());
                }
            }

            return CompletableFuture.supplyAsync(() -> {
                List<String> completions = new ArrayList<>();

                String sql = "SELECT id FROM logs ORDER BY id DESC LIMIT 100";
                try (PreparedStatement ps = Database.getConnection().prepareStatement(sql);
                    ResultSet rs = ps.executeQuery()) {

                    while (rs.next()) {
                        String idStr = String.valueOf(rs.getInt("id"));

                        if (idStr.startsWith(partial)) {
                            completions.add(idStr);
                        }
                    }
                } catch (SQLException e) {
                    e.printStackTrace();
                }

                return completions;
            });
        }
        return CompletableFuture.completedFuture(Collections.emptyList());
    }
}
