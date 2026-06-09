package datamon.redis.client;


import datamon.redis.config.RedisConfig;
import io.quarkus.runtime.ShutdownEvent;
import jakarta.enterprise.event.Observes;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XAddParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.resps.StreamPendingSummary;



public class RedisClient {
    private final JedisPool pool;

    public RedisClient() {
        RedisConfig config = RedisConfig.fromEnv();
        
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(config.getMaxTotal());
        
        if (config.getUsername() != null && !config.getUsername().isEmpty()) {
            this.pool = new JedisPool(poolConfig, config.getHost(), config.getPort(),
                    config.getUsername(), config.getPassword());
        } else if (config.getPassword() != null && !config.getPassword().isEmpty()) {
            this.pool = new JedisPool(poolConfig, config.getHost(), config.getPort(),
                    null, config.getPassword());
        } else {
            this.pool = new JedisPool(poolConfig, config.getHost(), config.getPort());
        }
    }

    public Jedis borrow() {
        return pool.getResource();
    }

    public boolean keyExists(String key) {
        try (Jedis jedis = borrow()) {
            return jedis.exists(key);
        }
    }

    public StreamEntryID xadd(String key, Map<String, String> fields) {
        try (Jedis jedis = borrow()) {
            return jedis.xadd(key, XAddParams.xAddParams(), fields);
        }
    }

    public long xlen(String key) {
        try (Jedis jedis = borrow()) {
            return jedis.xlen(key);
        }
    }

    public List<StreamEntry> xrevrange(String key, int count) {
        try (Jedis jedis = borrow()) {
            // For xrevrange, use null for start and end to get all entries, then limit
            // In Jedis, null parameters typically mean "unbounded"
            return jedis.xrevrange(key, (StreamEntryID) null, (StreamEntryID) null, count);
        }
    }

    public void xgroupCreate(String key, String group, StreamEntryID startId, boolean mkstream) {
        try (Jedis jedis = borrow()) {
            jedis.xgroupCreate(key, group, startId, mkstream);
        }
    }

    public List<Map.Entry<String, List<StreamEntry>>> xreadGroup(
            String group, String consumer, String key, StreamEntryID id, int count, long blockMs) {
        try (Jedis jedis = borrow()) {
            Map<String, StreamEntryID> streams = new HashMap<>();
            streams.put(key, id);
            XReadGroupParams params = XReadGroupParams.xReadGroupParams()
                    .count(count)
                    .block((int) blockMs);
            return jedis.xreadGroup(group, consumer, params, streams);
        }
    }

    public StreamPendingSummary xpending(String key, String group) {
        try (Jedis jedis = borrow()) {
            return jedis.xpending(key, group);
        }
    }

    public long xack(String key, String group, StreamEntryID... ids) {
        try (Jedis jedis = borrow()) {
            return jedis.xack(key, group, ids);
        }
    }

    public void shutdown() {
        if (pool != null && !pool.isClosed()) {
            pool.close();
        }
    }

    // Observer method for Quarkus shutdown
    public void onShutdown(@Observes ShutdownEvent event) {
        shutdown();
    }
}