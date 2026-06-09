package datamon.redis.service;


import redis.clients.jedis.DefaultJedisClientConfig;

/**
 * Factory for {@link DefaultJedisClientConfig} instances.
 *
 * <p>Centralises the authentication logic so all connection sites behave
 * consistently:
 * <ul>
 *   <li>No username, no password → no AUTH command sent
 *   <li>Password only            → {@code AUTH <password>}  (legacy requirepass)
 *   <li>Username + password      → {@code AUTH <username> <password>}  (ACL, Redis 6+)
 * </ul>
 *
 * <p>The {@code socketTimeoutMillis} and {@code blockingSocketTimeoutMillis}
 * parameters are intentionally separate because pub/sub subscribers must use
 * an infinite (0) socket timeout while regular command connections use the
 * configured timeout.
 */
public final class RedisClientConfig {

    private RedisClientConfig() {}

    /**
     * Builds a config for normal command connections (finite socket timeout).
     */
    public static DefaultJedisClientConfig forCommands(RedisSettings settings) {
        return build(settings, settings.timeoutMs(), settings.timeoutMs());
    }

    /**
     * Builds a config for a pub/sub subscriber (infinite socket timeout so
     * {@code psubscribe} never times out waiting for the next message).
     */
    public static DefaultJedisClientConfig forSubscriber(RedisSettings settings) {
        return build(settings, settings.timeoutMs(), 0);
    }

    // ── Internal ──────────────────────────────────────────────────────────────

    /**
     * @param connectTimeoutMs  TCP connection + initial handshake timeout
     * @param socketTimeoutMs   per-read timeout; 0 = infinite (required for blocking reads)
     */
    private static DefaultJedisClientConfig build(
            RedisSettings settings,
            int connectTimeoutMs,
            int socketTimeoutMs) {

        DefaultJedisClientConfig.Builder builder = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(connectTimeoutMs)
                .socketTimeoutMillis(socketTimeoutMs)
                .blockingSocketTimeoutMillis(socketTimeoutMs);

        String password = settings.password()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .orElse(null);

        String username = settings.username()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .orElse(null);

        if (password != null) {
            builder.password(password);
            if (username != null) {
                // ACL mode: AUTH <username> <password>
                builder.user(username);
            }
            // password-only: Jedis sends AUTH <password> (no user field needed)
        }
        // neither → no AUTH call at all

        return builder.build();
    }
}
