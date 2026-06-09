package datamon.redis.service.websocket;


import jakarta.websocket.Session;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.eclipse.microprofile.config.ConfigProvider;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;

public final class RedisKeyspaceNotifier {

    private static final Set<Session> SESSIONS = ConcurrentHashMap.newKeySet();
    private static final AtomicBoolean SUBSCRIBER_STARTED = new AtomicBoolean(false);
    private static final ExecutorService SUBSCRIBER_EXECUTOR = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "redis-keyspace-subscriber");
        thread.setDaemon(true);
        return thread;
    });

    private RedisKeyspaceNotifier() {
    }

    public static void register(Session session) {
        SESSIONS.add(session);
        startSubscriberIfNeeded();
        sendConnected(session);
    }

    public static void unregister(Session session) {
        SESSIONS.remove(session);
    }

    private static void startSubscriberIfNeeded() {
        if (!SUBSCRIBER_STARTED.compareAndSet(false, true)) {
            return;
        }

        SUBSCRIBER_EXECUTOR.submit(() -> {
            RedisConnectionSettings settings = RedisConnectionSettings.load();

            try (Jedis jedis = new Jedis(new HostAndPort(settings.host(), settings.port()), settings.clientConfig())) {
                // notify-keyspace-events is configured by RedisKeyspaceConfigurator
                // (at startup and every 2 minutes). No need to call CONFIG SET here.
                jedis.psubscribe(new RedisEventSubscriber(), "__keyspace@*__:*");
            } catch (Exception exception) {
                broadcast(new RedisEventPayload(
                        "redis-subscriber-error",
                        null,
                        null,
                        null,
                        "Failed to subscribe to Redis keyspace notifications: " + escapeJson(exception.getMessage()),
                        Instant.now().toString()
                ));
                SUBSCRIBER_STARTED.set(false);
            }
        });
    }

    private static void sendConnected(Session session) {
        if (!session.isOpen()) {
            return;
        }

        RedisEventPayload payload = new RedisEventPayload(
                "connected",
                null,
                null,
                null,
                "WebSocket connected. Listening for Redis keyspace notifications.",
                Instant.now().toString()
        );
        session.getAsyncRemote().sendText(payload.toJson());
    }

    private static void broadcast(RedisEventPayload payload) {
        String json = payload.toJson();

        for (Session session : SESSIONS) {
            if (!session.isOpen()) {
                SESSIONS.remove(session);
                continue;
            }
            session.getAsyncRemote().sendText(json);
        }
    }

    private static String escapeJson(String value) {
        if (value == null) {
            return "";
        }

        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\b", "\\b")
                .replace("\f", "\\f")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private static final class RedisEventSubscriber extends JedisPubSub {
        @Override
        public void onPMessage(String pattern, String channel, String message) {
            // __keyspace@*__:*  →  channel = "__keyspace@0__:<keyname>"
            //                      message = "<command>"  (e.g. "hset", "set", "del")
            RedisEventPayload payload = new RedisEventPayload(
                    "redis-key-event",
                    pattern,
                    channel,
                    message,                   // event  = the Redis command
                    extractKeyName(channel),   // key    = the Redis key name
                    Instant.now().toString()
            );
            broadcast(payload);
        }
    }

    private record RedisEventPayload(
            String type,
            String pattern,
            String channel,
            String event,
            String key,
            String emittedAt
    ) {
        String toJson() {
            return "{"
                    + "\"type\":\"" + escapeJson(type) + "\","
                    + "\"pattern\":" + nullable(pattern) + ","
                    + "\"channel\":" + nullable(channel) + ","
                    + "\"event\":" + nullable(event) + ","
                    + "\"key\":" + nullable(key) + ","
                    + "\"emittedAt\":\"" + escapeJson(emittedAt) + "\""
                    + "}";
        }

        private static String nullable(String value) {
            return value == null ? "null" : "\"" + escapeJson(value) + "\"";
        }
    }

    /**
     * Extracts the Redis key name from a keyspace notification channel.
     *
     * Channel format: __keyspace@&lt;db&gt;__:&lt;keyname&gt;
     * Example:        __keyspace@0__:user:profile:42  →  "user:profile:42"
     *
     * The key name may itself contain colons, so we split on the fixed
     * "__:" separator that ends the prefix rather than on the last colon.
     */
    private static String extractKeyName(String channel) {
        if (channel == null) {
            return null;
        }
        // Find the "__:" that closes the "__keyspace@<db>" prefix
        int prefixEnd = channel.indexOf("__:");
        if (prefixEnd >= 0 && prefixEnd + 3 < channel.length()) {
            return channel.substring(prefixEnd + 3);
        }
        return channel;
    }

    /**
     * Reads Redis connection parameters from environment variables, system
     * properties, or MicroProfile Config (application.properties) — in that
     * priority order — without requiring CDI injection (this class is static).
     *
     * <h3>Auth rules</h3>
     * <ul>
     *   <li>No password             → no AUTH sent
     *   <li>Password, no username   → {@code AUTH <password>}
     *   <li>Password + username     → {@code AUTH <username> <password>}
     * </ul>
     */
    private record RedisConnectionSettings(
            String host, int port, String username, String password, int timeoutMs) {

        static RedisConnectionSettings load() {
            return new RedisConnectionSettings(
                    read("redis.host",       "REDIS_HOST",       "localhost"),
                    Integer.parseInt(read("redis.port", "REDIS_PORT", "6379")),
                    read("redis.username",   "REDIS_USERNAME",   ""),
                    read("redis.password",   "REDIS_PASSWORD",   ""),
                    Integer.parseInt(read("redis.timeout-ms", "REDIS_TIMEOUT_MS", "2000"))
            );
        }

        DefaultJedisClientConfig clientConfig() {
            // connectionTimeoutMillis uses the configured value for the initial handshake.
            // socketTimeoutMillis / blockingSocketTimeoutMillis MUST be 0 (infinite):
            // psubscribe() blocks indefinitely waiting for the next message and will throw
            // SocketTimeoutException on any non-zero read deadline.
            DefaultJedisClientConfig.Builder builder = DefaultJedisClientConfig.builder()
                    .connectionTimeoutMillis(timeoutMs)
                    .socketTimeoutMillis(0)
                    .blockingSocketTimeoutMillis(0);

            String pw   = (password != null) ? password.trim() : "";
            String user = (username != null) ? username.trim() : "";

            if (!pw.isEmpty()) {
                builder.password(pw);
                if (!user.isEmpty()) {
                    builder.user(user);   // ACL mode: AUTH <user> <password>
                }
                // password-only: Jedis sends AUTH <password>
            }
            // neither → no AUTH

            return builder.build();
        }

        private static String read(String propertyName, String envName, String fallback) {
            String envValue = System.getenv(envName);
            if (envValue != null && !envValue.isBlank()) {
                return envValue;
            }
            return ConfigProvider.getConfig()
                    .getOptionalValue(propertyName, String.class)
                    .filter(value -> !value.isBlank())
                    .orElse(fallback);
        }
    }
}
