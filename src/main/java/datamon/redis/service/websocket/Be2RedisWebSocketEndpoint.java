package datamon.redis.service.websocket;


import datamon.redis.service.RedisKeyspaceConfigurator;
import jakarta.inject.Inject;
import jakarta.websocket.OnClose;
import jakarta.websocket.OnError;
import jakarta.websocket.OnOpen;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerEndpoint;

/**
 * WebSocket endpoint at /be2redis.
 *
 * Before registering a subscriber session, RedisKeyspaceConfigurator.ensureConfigured()
 * is called to guarantee that notify-keyspace-events is active in Redis.
 * The configurator also runs this at startup and refreshes it every 2 minutes,
 * so the ensureConfigured() call here is a fast no-op in the common case.
 */
@ServerEndpoint("/be2redis")
public class Be2RedisWebSocketEndpoint {

    @Inject
    RedisKeyspaceConfigurator configurator;

    @OnOpen
    public void onOpen(Session session) {
        // Guarantee notify-keyspace-events is set before the first event can
        // arrive on this session.
        configurator.ensureConfigured();
        RedisKeyspaceNotifier.register(session);
    }

    @OnClose
    public void onClose(Session session) {
        RedisKeyspaceNotifier.unregister(session);
    }

    @OnError
    public void onError(Session session, Throwable throwable) {
        RedisKeyspaceNotifier.unregister(session);
        throwable.printStackTrace();
    }
}
