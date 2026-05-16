package dev.endless.v4.velocity_Economy;

import com.google.inject.Inject;
import com.velocitypowered.api.command.CommandManager;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.proxy.ProxyShutdownEvent;
import com.velocitypowered.api.plugin.Plugin;
import com.velocitypowered.api.plugin.annotation.DataDirectory;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.messages.MinecraftChannelIdentifier;
import dev.endless.v4.velocity_Economy.commands.RollbackCommand;
import dev.endless.v4.velocity_Economy.listeners.EconomyMessageListener;
import dev.endless.v4.velocity_Economy.utils.Database;
import org.slf4j.Logger;
import org.spongepowered.configurate.ConfigurationNode;
import org.spongepowered.configurate.yaml.YamlConfigurationLoader;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

@Plugin(
        id = "velocity_economy",
        name = "Velocity_Economy",
        version = "1.0",
        description = "Economy for Chunkverse",
        url = "",
        authors = {"Endless v4"}
)
public class Main {

    private static Main instance;

    private final ProxyServer proxy;
    private final Logger logger;
    private final Path dataDirectory;
    public Database database;
    private ConfigurationNode config;

    public static final MinecraftChannelIdentifier ECONOMY_CHANNEL = MinecraftChannelIdentifier.create("chunkverse", "economy");

    @Inject
    public Main(ProxyServer proxy, Logger logger, @DataDirectory Path dataDirectory) {
        instance = this;
        this.proxy = proxy;
        this.logger = logger;
        this.dataDirectory = dataDirectory;
    }

    @Subscribe
    public void onProxyInitialization(ProxyInitializeEvent event) {
        loadConfig();

        String host = config.node("database", "host").getString("localhost");
        int port = config.node("database", "port").getInt(3306);
        String dbName = config.node("database", "database").getString("chunkverse");
        String user = config.node("database", "user").getString("root");
        String password = config.node("database", "password").getString("");

        database = new Database(logger);
        database.connect(host, port, dbName, user, password);

        proxy.getChannelRegistrar().register(ECONOMY_CHANNEL);
        proxy.getEventManager().register(this, new EconomyMessageListener(proxy, logger));

        CommandManager cm = proxy.getCommandManager();
        cm.register(cm.metaBuilder("rollback").build(), new RollbackCommand(proxy));

        logger.info("Velocity Economy has been enabled!");
    }

    private void loadConfig() {
        Path configFile = dataDirectory.resolve("config.yml");

        if (!Files.exists(dataDirectory)) {
            try {
                Files.createDirectories(dataDirectory);
            } catch (IOException e) {
                logger.error("Could not create data directory", e);
            }
        }

        if (!Files.exists(configFile)) {
            try (InputStream in = getClass().getResourceAsStream("/config.yml")) {
                if (in != null) {
                    Files.copy(in, configFile);
                }
                else {
                    Files.createFile(configFile);
                }
            } catch (IOException e) {
                logger.error("Could not save default config.yml", e);
            }
        }

        YamlConfigurationLoader loader = YamlConfigurationLoader.builder()
                .path(configFile)
                .build();

        try {
            config = loader.load();
        } catch (IOException e) {
            logger.error("Could not load config.yml", e);
        }
    }

    @Subscribe
    public void onProxyShutdown(ProxyShutdownEvent event) {
        if (database != null) {
            database.closePool();
        }
        logger.info("Velocity Economy has been disabled and pool closed.");
    }

    public static Main getInstance() { return instance; }
}
