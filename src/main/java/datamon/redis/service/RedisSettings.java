package datamon.redis.service;


import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import java.util.Optional;

/**
 * Typed configuration for Redis connection settings.
 *
 * <p>All properties can be supplied at runtime via (in priority order):
 * <ol>
 *   <li>CLI argument:         {@code java -jar app.jar --redis.host=myhost}
 *   <li>System property:      {@code java -Dredis.host=myhost -jar app.jar}
 *   <li>Environment variable: {@code REDIS_HOST=myhost java -jar app.jar}
 *   <li>application.properties defaults (localhost:6379, no auth)
 * </ol>
 *
 * <h3>Authentication modes</h3>
 * <ul>
 *   <li><b>No auth</b>        – omit both username and password
 *   <li><b>Password only</b>  – set {@code redis.password}; omit {@code redis.username}
 *                               (issues legacy {@code AUTH <password>})
 *   <li><b>ACL user+pass</b>  – set both; issues {@code AUTH <username> <password>}
 * </ul>
 */
@ConfigMapping(prefix = "redis")
public interface RedisSettings {

    /** Redis server hostname. Default: {@code localhost} */
    @WithDefault("localhost")
    String host();

    /** Redis server port. Default: {@code 6379} */
    @WithDefault("6379")
    int port();

    /**
     * Redis ACL username (Redis 6+).
     * Absent / empty = use implicit {@code default} user (password-only auth).
     * Env: {@code REDIS_USERNAME}
     */
    Optional<String> username();

    /**
     * Redis password.
     * Absent / empty = no authentication at all.
     * Env: {@code REDIS_PASSWORD}
     */
    Optional<String> password();

    /** Socket / connection timeout in milliseconds. Default: {@code 2000} */
    @WithDefault("2000")
    int timeoutMs();
}
