package datamon.redis.service;


import datamon.redis.service.websocket.RedisKeyspaceNotifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * REST API for managing the Redis endpoint being monitored.
 *
 * <pre>
 * GET  /api/connection   → current target (never includes the password)
 * POST /api/connection   → { "host": "...", "port": 6379, "username": "", "password": "" }
 *                          Tests the endpoint with PING, then switches all
 *                          monitoring (REST + keyspace subscriber) over to it.
 * </pre>
 */
@Path("/api/connection")
@ApplicationScoped
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class ConnectionResource {

    private static final Logger LOG = Logger.getLogger(ConnectionResource.class.getName());

    @Inject
    RedisConnectionManager connectionManager;

    @Inject
    RedisKeyspaceConfigurator configurator;

    @GET
    public Response status() {
        return Response.ok(statusPayload()).build();
    }

    @POST
    public Response connect(Map<String, Object> body) {
        RedisConnectionManager.Connection candidate;
        try {
            candidate = parse(body);
        } catch (Exception e) {
            return Response.status(400).entity(Map.of("error", e.getMessage())).build();
        }

        try {
            // PING-verifies the endpoint; the previous connection stays active on failure.
            connectionManager.apply(candidate);
        } catch (Exception e) {
            String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            LOG.log(Level.WARNING, "ConnectionResource: failed to connect to "
                    + candidate.host() + ":" + candidate.port() + " – " + message);
            return Response.status(400)
                    .entity(Map.of("error", "Could not connect to Redis at "
                            + candidate.host() + ":" + candidate.port() + ": " + message))
                    .build();
        }

        // Enable keyspace notifications on the new target, then swing the
        // WebSocket subscriber over to it.
        configurator.configureNow();
        RedisKeyspaceNotifier.onConnectionChanged();

        return Response.ok(statusPayload()).build();
    }

    private RedisConnectionManager.Connection parse(Map<String, Object> body) {
        if (body == null) {
            throw new IllegalArgumentException("Request body is required");
        }
        String host = asString(body.get("host"));
        int port = body.get("port") == null ? 6379 : asPort(body.get("port"));
        String username = asString(body.get("username"));
        String password = asString(body.get("password"));
        return new RedisConnectionManager.Connection(
                host, port, username, password, RedisConnectionManager.DEFAULT_TIMEOUT_MS);
    }

    private static String asString(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private static int asPort(Object value) {
        try {
            return value instanceof Number n ? n.intValue() : Integer.parseInt(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Redis port must be a number");
        }
    }

    private Map<String, Object> statusPayload() {
        Map<String, Object> payload = new LinkedHashMap<>();
        RedisConnectionManager.Connection connection = connectionManager.currentOrNull();
        payload.put("configured", connection != null);
        if (connection != null) {
            payload.put("host", connection.host());
            payload.put("port", connection.port());
            payload.put("username", connection.username() == null ? "" : connection.username());
            payload.put("authMode", connection.authMode());
            payload.put("keyspaceNotificationsConfigured", configurator.isConfigured());
        }
        return payload;
    }
}
