package datamon.redis.service;


import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Ensures Redis keyspace notifications are enabled at startup and kept
 * enabled via a periodic refresh every 2 minutes.
 *
 * This bean is the single owner of the CONFIG SET notify-keyspace-events
 * command.  The WebSocket endpoint calls ensureConfigured() before accepting
 * any subscriber session.
 */
@ApplicationScoped
public class RedisKeyspaceConfigurator {

    private static final Logger LOG = Logger.getLogger(RedisKeyspaceConfigurator.class.getName());

    static final String CONFIG_KEY   = "notify-keyspace-events";
    static final String CONFIG_FLAGS = "KEA";   // K=keyspace, E=keyevent, A=all-commands

    private static final long REFRESH_PERIOD_MINUTES = 2;

    @Inject
    RedisSettings redisSettings;

    /** True once at least one successful configSet has been confirmed. */
    private final AtomicBoolean configured = new AtomicBoolean(false);

    private ScheduledExecutorService scheduler;

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    void onStart(@Observes StartupEvent event) {
        String authMode = redisSettings.password()
                .map(p -> p.trim().isEmpty() ? "none" : null)
                .orElse("none");
        if (authMode == null) {
            authMode = redisSettings.username()
                    .map(u -> u.trim().isEmpty() ? "password-only" : "acl (user=" + u.trim() + ")")
                    .orElse("password-only");
        }
        LOG.info(String.format(
                "RedisKeyspaceConfigurator: connecting to Redis at %s:%d  auth=%s",
                redisSettings.host(), redisSettings.port(), authMode));
        configureNow();

        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "redis-keyspace-config-refresh");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(
                this::configureNow,
                REFRESH_PERIOD_MINUTES,
                REFRESH_PERIOD_MINUTES,
                TimeUnit.MINUTES
        );
        LOG.info("RedisKeyspaceConfigurator: refresh scheduler started (every "
                + REFRESH_PERIOD_MINUTES + " min)");
    }

    void onStop(@Observes ShutdownEvent event) {
        if (scheduler != null) {
            scheduler.shutdownNow();
            LOG.info("RedisKeyspaceConfigurator: scheduler stopped");
        }
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Guarantees that notify-keyspace-events is configured before the caller
     * proceeds.  If the last scheduled run already succeeded this is a fast
     * no-op (single atomic read).  Otherwise it performs a synchronous
     * configSet so callers (e.g. the WebSocket onOpen handler) are never left
     * waiting on a stale state.
     */
    public void ensureConfigured() {
        if (!configured.get()) {
            LOG.info("RedisKeyspaceConfigurator: ensureConfigured – not yet configured, applying now");
            configureNow();
        }
    }

    /** Returns whether the last configuration attempt succeeded. */
    public boolean isConfigured() {
        return configured.get();
    }

    // ── Internal ──────────────────────────────────────────────────────────────

    /**
     * Connects to Redis, reads the current notify-keyspace-events value, merges
     * the required flags, and issues CONFIG SET only when the value would change.
     * Thread-safe and idempotent.
     */
    void configureNow() {
        try (Jedis jedis = buildJedis()) {
            String current = jedis.configGet(CONFIG_KEY)
                                  .getOrDefault(CONFIG_KEY, "");

            if (containsAllFlags(current, CONFIG_FLAGS)) {
                LOG.fine("RedisKeyspaceConfigurator: notify-keyspace-events already has required flags ("
                        + current + ") – skipping configSet");
            } else {
                String merged = mergeFlags(current, CONFIG_FLAGS);
                jedis.configSet(CONFIG_KEY, merged);
                LOG.info("RedisKeyspaceConfigurator: CONFIG SET " + CONFIG_KEY + " " + merged);
            }

            configured.set(true);

        } catch (Exception e) {
            configured.set(false);
            LOG.log(Level.WARNING,
                    "RedisKeyspaceConfigurator: failed to configure notify-keyspace-events – "
                    + e.getMessage(), e);
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private Jedis buildJedis() {
        return new Jedis(
                new HostAndPort(redisSettings.host(), redisSettings.port()),
                RedisClientConfig.forCommands(redisSettings)
        );
    }

    private static boolean containsAllFlags(String current, String required) {
        if (current == null) return false;
        for (char flag : required.toCharArray()) {
            if (current.indexOf(flag) < 0) return false;
        }
        return true;
    }

    private static String mergeFlags(String current, String required) {
        StringBuilder sb = new StringBuilder(current == null ? "" : current);
        for (char flag : required.toCharArray()) {
            if (sb.indexOf(String.valueOf(flag)) < 0) sb.append(flag);
        }
        return sb.toString();
    }
}
