package datamon.redis.service;


import io.vertx.ext.web.Router;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.exceptions.JedisException;

/**
 * HTTP endpoint for /defaultconfig/ that handles GET requests only.
 * Diagnostic: reports the currently monitored Redis endpoint (set at runtime
 * through the dashboard) and verifies keyspace-notification configuration.
 */
@ApplicationScoped
public class DefaultConfig {

    @Inject
    RedisConnectionManager connectionManager;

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

    private void handleGetRequest(io.vertx.ext.web.RoutingContext context) {
        try {
            RedisConnectionManager.Connection connection = connectionManager.currentOrNull();
            if (connection == null) {
                context.response()
                        .setStatusCode(503)
                        .putHeader("Content-Type", "text/plain; charset=UTF-8")
                        .end(String.join("\n",
                                "Default Configuration Status",
                                "==========================",
                                "Redis Connection: ✗ NOT CONFIGURED",
                                "No Redis endpoint has been set yet.",
                                "Action Required: Open the dashboard and set one via the Redis Connection dialog "
                                        + "(POST /api/connection)."));
                return;
            }

            RedisOperationResult result = validateRedisConnectionAndConfigure(connection);

            String responseBody = buildResponse(connection, result);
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

    private RedisOperationResult validateRedisConnectionAndConfigure(
            RedisConnectionManager.Connection connection) {
        try (JedisPooled jedis = new JedisPooled(
                connection.hostAndPort(),
                RedisConnectionManager.forCommands(connection))) {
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
                    "Failed to connect to Redis on " + connection.host() + ":" + connection.port() + ": " + e.getMessage(),
                    null
            );
        }
    }

    private String buildResponse(RedisConnectionManager.Connection connection,
                                 RedisOperationResult result) {
        if (result.isSuccess()) {
            return String.join("\n",
                    "Default Configuration Status",
                    "==========================",
                    "Redis Connection: ✓ ESTABLISHED",
                    "Redis Host: " + connection.host(),
                    "Redis Port: " + connection.port(),
                    "Redis Auth: " + connection.authMode(),
                    "Redis Timeout: " + connection.timeoutMs() + "ms",
                    "Configuration Command: CONFIG SET " + REDIS_CONFIG_COMMAND + " " + REDIS_CONFIG_VALUE,
                    "Configuration Response: " + result.getDetails(),
                    "Additional Info: " + result.getMessage()
            );
        }

        return String.join("\n",
                "Default Configuration Status",
                "==========================",
                "Redis Connection: ✗ FAILED",
                "Redis Host: " + connection.host(),
                "Redis Port: " + connection.port(),
                "Redis Auth: " + connection.authMode(),
                "Redis Timeout: " + connection.timeoutMs() + "ms",
                "Error: " + result.getMessage(),
                "Action Required: Check Redis server status and connection parameters"
        );
    }

    /**
     * Helper class to encapsulate Redis operation results.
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
