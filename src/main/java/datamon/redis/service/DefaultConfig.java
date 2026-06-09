package datamon.redis.service;


import io.vertx.ext.web.Router;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.exceptions.JedisException;

/**
 * HTTP endpoint for /defaultconfig/ that handles GET requests only.
 * Uses Redis connection settings from application.properties via ConfigMapping.
 *
 * Features:
 * - GET-only endpoint with proper HTTP method handling
 * - Redis connection configuration from application.properties
 * - Error handling for connection failures
 * - Redis configuration via CONFIG SET command
 * - Clear, human-readable responses
 */
@ApplicationScoped
public class DefaultConfig {

    @Inject
    private RedisSettings redisSettings;

    private static final String REDIS_CONFIG_COMMAND = "notify-keyspace-events";
    private static final String REDIS_CONFIG_VALUE = "nAKE";

    /**
     * Registers HTTP routes at application startup.
     * Configures GET handler for /defaultconfig/ with proper method validation.
     */
    void registerRoutes(@Observes Router router) {
        router.get("/defaultconfig/").handler(this::handleGetRequest);

        router.route("/defaultconfig/").handler(context -> {
            context.response()
                    .setStatusCode(501)
                    .setStatusMessage("Not Implemented")
                    .putHeader("Content-Type", "text/plain; charset=UTF-8")
                    .end("This endpoint only supports GET requests. Other methods are not implemented.");
        });
    }

    /**
     * Handles GET requests to /defaultconfig/.
     *
     * Process flow:
     * 1. Validate Redis connection using settings from application.properties
     * 2. If connection fails, return HTTP 503 Service Unavailable
     * 3. If connection succeeds, execute CONFIG SET command
     * 4. Return appropriate response based on operation result
     */
    private void handleGetRequest(io.vertx.ext.web.RoutingContext context) {
        try {
            RedisOperationResult result = validateRedisConnectionAndConfigure();

            String responseBody = buildResponse(result);
            int statusCode = result.isSuccess() ? 200 : 503;

            context.response()
                    .setStatusCode(statusCode)
                    .putHeader("Content-Type", "text/plain; charset=UTF-8")
                    .end(responseBody);

        } catch (Exception e) {
            context.response()
                    .setStatusCode(500)
                    .putHeader("Content-Type", "text/plain; charset=UTF-8")
                    .end("Internal server error: " + e.getMessage());
        }
    }

    /**
     * Validates Redis connection and executes configuration command.
     * Uses connection settings injected from application.properties via ConfigMapping.
     *
     * @return Result object containing operation status and details
     */
    private RedisOperationResult validateRedisConnectionAndConfigure() {
        try (JedisPooled jedis = new JedisPooled(
                new HostAndPort(redisSettings.host(), redisSettings.port()),
                RedisClientConfig.forCommands(redisSettings))) {
            String pingResponse = jedis.ping();
            if (!"PONG".equals(pingResponse)) {
                throw new JedisException("Redis ping returned unexpected response: " + pingResponse);
            }

            String configResponse = jedis.configSet(REDIS_CONFIG_COMMAND, REDIS_CONFIG_VALUE);

            return new RedisOperationResult(
                    true,
                    "Successfully connected to Redis and configured notifications",
                    configResponse
            );

        } catch (JedisException e) {
            return new RedisOperationResult(
                    false,
                    "Failed to connect to Redis on " + redisSettings.host() + ":" + redisSettings.port() + ": " + e.getMessage(),
                    null
            );
        }
    }

    /**
     * Builds appropriate response message based on Redis operation result.
     */
    private String buildResponse(RedisOperationResult result) {
        String authStatus = redisSettings.password()
                .map(p -> p.trim().isEmpty() ? "none" : null).orElse("none");
        if (authStatus == null) {
            authStatus = redisSettings.username()
                    .map(u -> u.trim().isEmpty() ? "password-only" : "acl (user=" + u.trim() + ")")
                    .orElse("password-only");
        }

        if (result.isSuccess()) {
            return String.join("\n",
                    "Default Configuration Status",
                    "==========================",
                    "Redis Connection: ✓ ESTABLISHED",
                    "Redis Host: " + redisSettings.host(),
                    "Redis Port: " + redisSettings.port(),
                    "Redis Auth: " + authStatus,
                    "Redis Timeout: " + redisSettings.timeoutMs() + "ms",
                    "Configuration Command: CONFIG SET " + REDIS_CONFIG_COMMAND + " " + REDIS_CONFIG_VALUE,
                    "Configuration Response: " + result.getDetails(),
                    "Additional Info: " + result.getMessage()
            );
        }

        return String.join("\n",
                "Default Configuration Status",
                "==========================",
                "Redis Connection: ✗ FAILED",
                "Redis Host: " + redisSettings.host(),
                "Redis Port: " + redisSettings.port(),
                "Redis Auth: " + authStatus,
                "Redis Timeout: " + redisSettings.timeoutMs() + "ms",
                "Error: " + result.getMessage(),
                "Action Required: Check Redis server status and connection parameters"
        );
    }

    /**
     * Helper class to encapsulate Redis operation results.
     * Provides clear structure for success/failure states and associated messages.
     */
    private static class RedisOperationResult {
        private final boolean success;
        private final String message;
        private final String details;

        public RedisOperationResult(boolean success, String message, String details) {
            this.success = success;
            this.message = message;
            this.details = details;
        }

        public boolean isSuccess() {
            return success;
        }

        public String getMessage() {
            return message;
        }

        public String getDetails() {
            return details;
        }
    }
}
