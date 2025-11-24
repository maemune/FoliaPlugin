package jp.example.foliastatus;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import okhttp3.*;
import org.bukkit.Bukkit;
import org.bukkit.plugin.java.JavaPlugin;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.concurrent.*;

public final class FoliaStatusPlugin extends JavaPlugin {
    private final ObjectMapper mapper = new ObjectMapper();
    private HttpServer httpServer;
    private ScheduledExecutorService scheduler;
    private volatile Status cachedStatus = new Status();
    private OkHttpClient httpClient;

    @Override
    public void onEnable() {
        saveDefaultConfig();
        httpClient = new OkHttpClient();

        // Scheduler with parallelism: use a cached thread pool for async tasks
        scheduler = Executors.newScheduledThreadPool(Math.max(2, Runtime.getRuntime().availableProcessors()));

        int port = getConfig().getInt("http-port", 8765);
        try {
            httpServer = HttpServer.create(new InetSocketAddress(port), 0);
            httpServer.createContext("/status", exchange -> {
                String response = mapper.writeValueAsString(getCachedStatus());
                exchange.getResponseHeaders().add("Content-Type","application/json; charset=utf-8");
                exchange.sendResponseHeaders(200, response.getBytes().length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(response.getBytes());
                }
            });
            httpServer.setExecutor(Executors.newCachedThreadPool());
            httpServer.start();
            getLogger().info("Status HTTP server started on port " + port);
        } catch (Exception e) {
            getLogger().severe("Failed to start HTTP server: " + e.getMessage());
            e.printStackTrace();
        }

        // Schedule update task every 60s (configurable)
        long interval = getConfig().getLong("update-interval-seconds", 60);
        scheduler.scheduleAtFixedRate(this::updateStatus, 0, interval, TimeUnit.SECONDS);
    }

    @Override
    public void onDisable() {
        if (httpServer != null) httpServer.stop(0);
        if (scheduler != null) scheduler.shutdownNow();
    }

    private void updateStatus() {
        // Run player counting and other potentially blocking ops asynchronously
        CompletableFuture
            .supplyAsync(this::collectStatus, scheduler)
            .thenAccept(status -> {
                cachedStatus = status;
                // optional push to discord receiver
                String pushUrl = getConfig().getString("discord-push-url", "");
                if (pushUrl != null && !pushUrl.isBlank()) {
                    pushToReceiver(pushUrl, status);
                }
            })
            .exceptionally(t -> { getLogger().severe("Error updating status: " + t); return null; });
    }

    private Status collectStatus() {
        Status s = new Status();
        s.online = true; // server is running if plugin runs
        s.players = Bukkit.getOnlinePlayers().size();
        s.maxPlayers = Bukkit.getMaxPlayers();
        long restartAt = getConfig().getLong("restart-timestamp", 0L);
        if (restartAt <= 0) {
            long fallbackInterval = getConfig().getLong("restart-interval-seconds", 0L);
            if (fallbackInterval > 0) {
                restartAt = Instant.now().getEpochSecond() + fallbackInterval;
            }
        }
        s.restartAtEpoch = restartAt;
        s.serverName = getConfig().getString("server-name", Bukkit.getServer().getName());
        s.logoUrl = getConfig().getString("logo_url", "");
        s.timestamp = Instant.now().getEpochSecond();
        return s;
    }

    private void pushToReceiver(String url, Status s) {
        try {
            String json = mapper.writeValueAsString(s);
            RequestBody body = RequestBody.create(json, MediaType.get("application/json; charset=utf-8"));
            Request req = new Request.Builder().url(url).post(body).build();
            httpClient.newCall(req).enqueue(new Callback() {
                @Override public void onFailure(Call call, IOException e) {
                    getLogger().warning("Failed to push status: " + e.getMessage());
                }
                @Override public void onResponse(Call call, Response response) throws IOException {
                    response.close();
                }
            });
        } catch (Exception e) {
            getLogger().warning("pushToReceiver error: " + e.getMessage());
        }
    }

    private Status getCachedStatus() {
        return cachedStatus;
    }

    // Simple DTO
    public static class Status {
        public boolean online;
        public int players;
        public int maxPlayers;
        public long restartAtEpoch; // unix seconds, 0 = unknown
        public String serverName;
        public long timestamp;
        public String logoUrl;
    }
}
