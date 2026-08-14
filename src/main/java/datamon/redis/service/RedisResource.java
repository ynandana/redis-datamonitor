package datamon.redis.service;


import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.*;
import java.util.stream.Collectors;
import redis.clients.jedis.*;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;


/**
 * REST API for Redis data manipulation.
 * Supports String, Hash, List, Set, Sorted Set, and Stream types.
 */
@Path("/api/redis")
@ApplicationScoped
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class RedisResource {

    /** Max keys examined by /recent — bounds latency on very large databases. */
    private static final int RECENT_SCAN_CAP = 20000;

    @Inject
    RedisConnectionManager connectionManager;

    private JedisPooled getJedis() {
        RedisConnectionManager.Connection connection = connectionManager.require();
        return new JedisPooled(
                connection.hostAndPort(),
                RedisConnectionManager.forCommands(connection));
    }

    // ── Keys ──────────────────────────────────────────────────────────────────

    @GET
    @Path("/keys")
    public Response listKeys(@QueryParam("pattern") @DefaultValue("*") String pattern) {
        try (JedisPooled jedis = getJedis()) {
            List<Map<String, Object>> result = new ArrayList<>();
            ScanResult<String> scan = jedis.scan("0", new ScanParams().match(pattern).count(200));
            List<String> keys = scan.getResult();
            for (String key : keys) {
                Map<String, Object> info = new LinkedHashMap<>();
                info.put("key", key);
                String type = jedis.type(key);
                info.put("type", type);
                long ttl = jedis.ttl(key);
                info.put("ttl", ttl);
                result.add(info);
            }
            result.sort(Comparator.comparing(m -> (String) m.get("key")));
            return Response.ok(Map.of("keys", result, "count", result.size())).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    /**
     * Returns up to {@code limit} keys ordered by recency of activity,
     * most-recent first.
     *
     * <p>Redis does not record insertion timestamps, so recency is
     * approximated with {@code OBJECT IDLETIME} (seconds since the key was
     * last written or read). Keys are collected with a full cursor SCAN
     * (capped at {@link #RECENT_SCAN_CAP} keys to bound latency on huge
     * databases), then idle times are fetched in one pipeline round-trip.
     *
     * <p>Note: on servers with an LFU {@code maxmemory-policy}, OBJECT
     * IDLETIME is unavailable; such keys sort last and the response flags
     * {@code "idleUnavailable": true}.
     */
    @GET
    @Path("/recent")
    public Response recentKeys(@QueryParam("limit") @DefaultValue("50") int limitParam) {
        final int limit = Math.max(1, Math.min(500, limitParam));
        try (JedisPooled jedis = getJedis()) {
            List<String> keys = new ArrayList<>();
            String cursor = "0";
            ScanParams params = new ScanParams().count(500);
            do {
                ScanResult<String> scan = jedis.scan(cursor, params);
                cursor = scan.getCursor();
                keys.addAll(scan.getResult());
            } while (!"0".equals(cursor) && keys.size() < RECENT_SCAN_CAP);
            boolean truncated = !"0".equals(cursor);

            // One pipeline round-trip for idletime + type + ttl of every key
            Pipeline pipe = jedis.pipelined();
            List<redis.clients.jedis.Response<Long>> idles = new ArrayList<>(keys.size());
            List<redis.clients.jedis.Response<String>> types = new ArrayList<>(keys.size());
            List<redis.clients.jedis.Response<Long>> ttls = new ArrayList<>(keys.size());
            for (String key : keys) {
                idles.add(pipe.objectIdletime(key));
                types.add(pipe.type(key));
                ttls.add(pipe.ttl(key));
            }
            pipe.sync();

            boolean idleUnavailable = false;
            List<Map<String, Object>> entries = new ArrayList<>(keys.size());
            for (int i = 0; i < keys.size(); i++) {
                String type;
                long ttl;
                Long idle;
                try {
                    type = types.get(i).get();
                    ttl = ttls.get(i).get();
                } catch (Exception e) {
                    continue; // key vanished between SCAN and pipeline
                }
                if ("none".equals(type)) {
                    continue; // expired/deleted since the SCAN
                }
                try {
                    idle = idles.get(i).get();
                } catch (Exception e) {
                    idle = null; // e.g. LFU eviction policy: OBJECT IDLETIME errors
                    idleUnavailable = true;
                }
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("key", keys.get(i));
                entry.put("type", type);
                entry.put("ttl", ttl);
                entry.put("idleSeconds", idle);
                entries.add(entry);
            }

            entries.sort(Comparator.comparingLong(
                    m -> m.get("idleSeconds") == null ? Long.MAX_VALUE : (Long) m.get("idleSeconds")));
            List<Map<String, Object>> top = entries.size() > limit ? entries.subList(0, limit) : entries;

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("keys", top);
            body.put("count", top.size());
            body.put("scanned", keys.size());
            body.put("truncated", truncated);
            body.put("idleUnavailable", idleUnavailable);
            return Response.ok(body).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @GET
    @Path("/key/{key}")
    public Response getKey(@PathParam("key") String key) {
        try (JedisPooled jedis = getJedis()) {
            String type = jedis.type(key);
            if ("none".equals(type)) {
                return Response.status(404).entity(Map.of("error", "Key not found")).build();
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("key", key);
            result.put("type", type);
            result.put("ttl", jedis.ttl(key));
            result.put("value", readValue(jedis, key, type));
            return Response.ok(result).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @DELETE
    @Path("/key/{key}")
    public Response deleteKey(@PathParam("key") String key) {
        try (JedisPooled jedis = getJedis()) {
            long deleted = jedis.del(key);
            return Response.ok(Map.of("deleted", deleted)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @POST
    @Path("/key/{key}/expire")
    public Response setExpire(@PathParam("key") String key, Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            long seconds = ((Number) body.get("seconds")).longValue();
            long result = jedis.expire(key, seconds);
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── String ────────────────────────────────────────────────────────────────

    @POST
    @Path("/string")
    public Response setString(Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            String key = (String) body.get("key");
            String value = (String) body.get("value");
            Object ttlObj = body.get("ttl");
            String result;
            if (ttlObj != null) {
                long ttl = ((Number) ttlObj).longValue();
                result = jedis.setex(key, ttl, value);
            } else {
                result = jedis.set(key, value);
            }
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── Hash ──────────────────────────────────────────────────────────────────

    @POST
    @Path("/hash")
    public Response setHash(Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            String key = (String) body.get("key");
            @SuppressWarnings("unchecked")
            Map<String, String> fields = (Map<String, String>) body.get("fields");
            long result = jedis.hset(key, fields);
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @DELETE
    @Path("/hash/{key}/{field}")
    public Response deleteHashField(@PathParam("key") String key, @PathParam("field") String field) {
        try (JedisPooled jedis = getJedis()) {
            long result = jedis.hdel(key, field);
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── List ──────────────────────────────────────────────────────────────────

    @POST
    @Path("/list")
    public Response pushList(Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            String key = (String) body.get("key");
            @SuppressWarnings("unchecked")
            List<String> values = (List<String>) body.get("values");
            String direction = (String) body.getOrDefault("direction", "right");
            long result = "left".equals(direction)
                    ? jedis.lpush(key, values.toArray(new String[0]))
                    : jedis.rpush(key, values.toArray(new String[0]));
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @DELETE
    @Path("/list/{key}/pop")
    public Response popList(@PathParam("key") String key, @QueryParam("direction") @DefaultValue("right") String direction) {
        try (JedisPooled jedis = getJedis()) {
            String value = "left".equals(direction) ? jedis.lpop(key) : jedis.rpop(key);
            return Response.ok(Map.of("value", value != null ? value : "")).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── Set ───────────────────────────────────────────────────────────────────

    @POST
    @Path("/set")
    public Response addSet(Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            String key = (String) body.get("key");
            @SuppressWarnings("unchecked")
            List<String> members = (List<String>) body.get("members");
            long result = jedis.sadd(key, members.toArray(new String[0]));
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @DELETE
    @Path("/set/{key}/{member}")
    public Response removeSetMember(@PathParam("key") String key, @PathParam("member") String member) {
        try (JedisPooled jedis = getJedis()) {
            long result = jedis.srem(key, member);
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── Sorted Set ────────────────────────────────────────────────────────────

    @POST
    @Path("/zset")
    public Response addZSet(Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            String key = (String) body.get("key");
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> members = (List<Map<String, Object>>) body.get("members");
            Map<String, Double> scoreMap = new LinkedHashMap<>();
            for (Map<String, Object> m : members) {
                scoreMap.put((String) m.get("member"), ((Number) m.get("score")).doubleValue());
            }
            long result = jedis.zadd(key, scoreMap);
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    @DELETE
    @Path("/zset/{key}/{member}")
    public Response removeZSetMember(@PathParam("key") String key, @PathParam("member") String member) {
        try (JedisPooled jedis = getJedis()) {
            long result = jedis.zrem(key, member);
            return Response.ok(Map.of("result", result)).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── Stream ────────────────────────────────────────────────────────────────

    @POST
    @Path("/stream")
    public Response addStream(Map<String, Object> body) {
        try (JedisPooled jedis = getJedis()) {
            String key = (String) body.get("key");
            @SuppressWarnings("unchecked")
            Map<String, String> fields = (Map<String, String>) body.get("fields");
            StreamEntryID entryId = jedis.xadd(key, StreamEntryID.NEW_ENTRY, fields);
            return Response.ok(Map.of("id", entryId.toString())).build();
        } catch (Exception e) {
            return error(e);
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private Object readValue(JedisPooled jedis, String key, String type) {
        return switch (type) {
            case "string" -> jedis.get(key);
            case "hash" -> jedis.hgetAll(key);
            case "list" -> jedis.lrange(key, 0, 99);
            case "set" -> new ArrayList<>(jedis.smembers(key));
            case "zset" -> jedis.zrangeWithScores(key, 0, 99).stream()
                    .map(t -> Map.of("member", t.getElement(), "score", t.getScore()))
                    .collect(Collectors.toList());
            case "stream" -> {
                List<Map<String, Object>> entries = new ArrayList<>();
                jedis.xrange(key, (StreamEntryID) null, (StreamEntryID) null, 50)
                        .forEach(e -> entries.add(Map.of("id", e.getID().toString(), "fields", e.getFields())));
                yield entries;
            }
            default -> null;
        };
    }

    private Response error(Exception e) {
        int status = e instanceof RedisConnectionManager.NotConnectedException ? 503 : 500;
        return Response.status(status).entity(Map.of("error", e.getMessage())).build();
    }
}

