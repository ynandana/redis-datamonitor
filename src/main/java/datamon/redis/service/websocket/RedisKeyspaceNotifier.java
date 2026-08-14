package datamon.redis.service.websocket;


import datamon.redis.service.RedisConnectionManager;
import jakarta.enterprise.inject.spi.CDI;
import jakarta.websocket.Session;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Broadcasts Redis keyspace notifications to all connected WebSocket sessions.
 *
 * <p>The subscriber thread targets whatever endpoint is currently held by
 * {@link RedisConnectionManager}. It starts lazily — once a connection has
 * been configured through the UI and at least one WebSocket session is open —
 * and is restarted whenever the user points monitoring at a different Redis
 * endpoint ({@link #onConnectionChanged()}).
 */
public final class RedisKeyspaceNotifier {

    private static final Set<Session> SESSIONS = ConcurrentHashMap.newKeySet();
    private static final Object SUBSCRIBER_LOCK = new Object();
    private static SubscriberTask subscriber;   // guarded by SUBSCRIBER_LOCK

    private RedisKeyspaceNotifier() {
    }

    public static void register(Session session) {
        SESSIONS.add(session);
        ensureSubscriberRunning();
        sendConnected(session);
    }

    public static void unregister(Session session) {
        SESSIONS.remove(session);
    }

    /**
     * Called after the monitored Redis endpoint changes: tears down the old
     * subscriber (if any), starts one against the new endpoint, and tells all
     * connected browsers so they can reset their session state.
     */
    public static void onConnectionChanged() {
        RedisConnectionManager.Connection connection = manager().currentOrNull();

        synchronized (SUBSCRIBER_LOCK) {
            if (subscriber != null) {
                subscriber.stop();
                subscriber = null;
            }
            if (connection != null) {
                subscriber = new SubscriberTask(connection);
                subscriber.start();
            }
        }

        if (connection != null) {
            broadcast(new RedisEventPayload(
                    "redis-target-changed",
                    null,
                    null,
                    null,
                    "Monitoring switched to Redis at " + connection.host() + ":" + connection.port(),
                    Instant.now().toString()
            ));
        }
    }

    private static void ensureSubscriberRunning() {
        RedisConnectionManager.Connection connection = manager().currentOrNull();
        if (connection == null) {
            return; // nothing to subscribe to until the user configures an endpoint
        }
        synchronized (SUBSCRIBER_LOCK) {
            if (subscriber != null && subscriber.isAlive()) {
                return;
            }
            subscriber = new SubscriberTask(connection);
            subscriber.start();
        }
    }

    private static RedisConnectionManager manager() {
        return CDI.current().select(RedisConnectionManager.class).get();
    }

    private static void sendConnected(Session session) {
        if (!session.isOpen()) {
            return;
        }

        boolean configured = manager().isConfigured();
        RedisEventPayload payload = new RedisEventPayload(
                "connected",
                null,
                null,
                null,
                configured
                        ? "WebSocket connected. Listening for Redis keyspace notifications."
                        : "WebSocket connected. No Redis endpoint configured yet — set one via the Redis Connection dialog.",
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

    // ── Subscriber task ───────────────────────────────────────────────────────

    /**
     * One blocking psubscribe loop bound to a fixed endpoint snapshot. A task
     * is never reused: switching endpoints stops this task and starts a new one.
     */
    private static final class SubscriberTask implements Runnable {

        private final RedisConnectionManager.Connection connection;
        private final Thread thread;
        private volatile boolean stopRequested;
        private volatile Jedis jedis;
        private volatile JedisPubSub pubSub;

        SubscriberTask(RedisConnectionManager.Connection connection) {
            this.connection = connection;
            this.thread = new Thread(this, "redis-keyspace-subscriber");
            this.thread.setDaemon(true);
        }

        void start() {
            thread.start();
        }

        boolean isAlive() {
            return thread.isAlive();
        }

        @Override
        public void run() {
            try (Jedis j = new Jedis(connection.hostAndPort(),
                    RedisConnectionManager.forSubscriber(connection))) {
                jedis = j;
                pubSub = new RedisEventSubscriber();
                // notify-keyspace-events is configured by RedisKeyspaceConfigurator.
                j.psubscribe(pubSub, "__keyspace@*__:*");
            } catch (Exception exception) {
                if (!stopRequested) {
                    broadcast(new RedisEventPayload(
                            "redis-subscriber-error",
                            null,
                            null,
                            null,
                            "Failed to subscribe to Redis keyspace notifications: "
                                    + escapeJson(exception.getMessage()),
                            Instant.now().toString()
                    ));
                }
            }
        }

        /** Unsubscribes and force-closes the socket to unblock the psubscribe loop. */
        void stop() {
            stopRequested = true;
            try {
                JedisPubSub p = pubSub;
                if (p != null && p.isSubscribed()) {
                    p.punsubscribe();
                }
            } catch (Exception ignored) {
            }
            try {
                Jedis j = jedis;
                if (j != null) {
                    j.close();
                }
            } catch (Exception ignored) {
            }
        }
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
}
