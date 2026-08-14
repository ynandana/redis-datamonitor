package datamon.redis.service;


import jakarta.enterprise.context.ApplicationScoped;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

/**
 * Single source of truth for the Redis endpoint being monitored.
 *
 * <p>The application starts with <b>no</b> Redis connection. The endpoint
 * (host, port, username, password) is supplied at runtime by the web UI via
 * {@code POST /api/connection} and can be replaced at any time. All Redis
 * consumers (REST API, keyspace configurator, WebSocket subscriber) read the
 * current connection from this bean.
 *
 * <h3>Authentication modes</h3>
 * <ul>
 *   <li>No username, no password → no AUTH command sent
 *   <li>Password only            → {@code AUTH <password>}  (legacy requirepass)
 *   <li>Username + password      → {@code AUTH <username> <password>}  (ACL, Redis 6+)
 * </ul>
 */
@ApplicationScoped
public class RedisConnectionManager {

    private static final Logger LOG = Logger.getLogger(RedisConnectionManager.class.getName());

    public static final int DEFAULT_TIMEOUT_MS = 2000;

    /** Immutable snapshot of a Redis endpoint. username/password may be null. */
    public record Connection(String host, int port, String username, String password, int timeoutMs) {

        public Connection {
            if (host == null || host.isBlank()) {
                throw new IllegalArgumentException("Redis host is required");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Redis port must be between 1 and 65535");
            }
            host = host.trim();
            username = normalize(username);
            password = normalize(password);
        }

        private static String normalize(String value) {
            if (value == null) return null;
            String trimmed = value.trim();
            return trimmed.isEmpty() ? null : trimmed;
        }

        public HostAndPort hostAndPort() {
            return new HostAndPort(host, port);
        }

        /** Human-readable auth mode, never revealing the password. */
        public String authMode() {
            if (password == null) return "none";
            return username == null ? "password-only" : "acl (user=" + username + ")";
        }
    }

    /** Thrown by {@link #require()} when no connection has been configured yet. */
    public static class NotConnectedException extends RuntimeException {
        public NotConnectedException() {
            super("No Redis connection configured. Set one via POST /api/connection (or the dashboard's Redis Connection dialog).");
        }
    }

    private final AtomicReference<Connection> current = new AtomicReference<>();

    public boolean isConfigured() {
        return current.get() != null;
    }

    /** The current connection, or {@code null} if none has been configured. */
    public Connection currentOrNull() {
        return current.get();
    }

    /** The current connection; throws {@link NotConnectedException} if unset. */
    public Connection require() {
        Connection connection = current.get();
        if (connection == null) {
            throw new NotConnectedException();
        }
        return connection;
    }

    /**
     * Verifies the candidate endpoint with a PING, then makes it the current
     * connection. Throws (and leaves the previous connection untouched) if the
     * endpoint is unreachable or authentication fails.
     */
    public void apply(Connection candidate) {
        try (Jedis jedis = new Jedis(candidate.hostAndPort(), forCommands(candidate))) {
            String pong = jedis.ping();
            if (!"PONG".equals(pong)) {
                throw new IllegalStateException("Unexpected PING response: " + pong);
            }
        }
        Connection previous = current.getAndSet(candidate);
        LOG.info(String.format(
                "RedisConnectionManager: now monitoring %s:%d (auth=%s)%s",
                candidate.host(), candidate.port(), candidate.authMode(),
                previous == null ? "" : " — replaced " + previous.host() + ":" + previous.port()));
    }

    // ── Jedis client config builders ─────────────────────────────────────────

    /** Config for normal command connections (finite socket timeout). */
    public static DefaultJedisClientConfig forCommands(Connection connection) {
        return build(connection, connection.timeoutMs());
    }

    /**
     * Config for a pub/sub subscriber: infinite (0) socket timeout so a
     * blocking {@code psubscribe} never times out waiting for the next message.
     */
    public static DefaultJedisClientConfig forSubscriber(Connection connection) {
        return build(connection, 0);
    }

    private static DefaultJedisClientConfig build(Connection connection, int socketTimeoutMs) {
        DefaultJedisClientConfig.Builder builder = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(connection.timeoutMs())
                .socketTimeoutMillis(socketTimeoutMs)
                .blockingSocketTimeoutMillis(socketTimeoutMs);

        if (connection.password() != null) {
            builder.password(connection.password());
            if (connection.username() != null) {
                builder.user(connection.username());
            }
        }
        return builder.build();
    }
}
