package datamon.redis;


import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPooled;


public class Main {

    public static void main(String[] args) {
    	
        System.setProperty(
                "java.util.logging.manager",
                "org.jboss.logmanager.LogManager"
            );

        // Enable this to kickstart Quarkus engine
        // io.quarkus.runtime.Quarkus.run(args);
    	
        RedisSettings settings = RedisSettings.load();

        try (JedisPooled jedis = new JedisPooled(new HostAndPort(settings.host(), settings.port()), settings.clientConfig())) {
            if (jedis.ping().equals("PONG")) {
                System.out.println("Connected to Redis!");
                jedis.set("key", "value");
                System.out.println("Value: " + jedis.get("key"));
            } else {
                System.out.println("Failed to connect to Redis.");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    record RedisSettings(String host, int port, String password, int timeoutMs) {
        static RedisSettings load() {
            Properties properties = new Properties();

            try (InputStream input = Main.class.getClassLoader().getResourceAsStream("application.properties")) {
                if (input != null) {
                    properties.load(input);
                }
            } catch (IOException e) {
                throw new IllegalStateException("Unable to read application.properties", e);
            }

            String host = resolve(properties, "redis.host", "REDIS_HOST", "localhost");
            int port = Integer.parseInt(resolve(properties, "redis.port", "REDIS_PORT", "6379"));
            String password = resolve(properties, "redis.password", "REDIS_PASSWORD", "");
            int timeoutMs = Integer.parseInt(resolve(properties, "redis.timeout-ms", "REDIS_TIMEOUT_MS", "2000"));

            return new RedisSettings(host, port, password, timeoutMs);
        }

        DefaultJedisClientConfig clientConfig() {
            DefaultJedisClientConfig.Builder builder = DefaultJedisClientConfig.builder()
                    .socketTimeoutMillis(timeoutMs)
                    .connectionTimeoutMillis(timeoutMs)
                    .blockingSocketTimeoutMillis(timeoutMs);

            if (!password.isBlank()) {
                builder.password(password);
            }

            return builder.build();
        }

        private static String resolve(Properties properties, String propertyKey, String envKey, String fallback) {
            String envValue = System.getenv(envKey);
            if (envValue != null && !envValue.isBlank()) {
                return envValue;
            }

            String propertyValue = properties.getProperty(propertyKey);
            if (propertyValue == null || propertyValue.isBlank()) {
                return fallback;
            }

            return expandPlaceholders(propertyValue, fallback);
        }

        private static String expandPlaceholders(String value, String fallback) {
            if (!value.startsWith("${") || !value.endsWith("}")) {
                return value;
            }

            String content = value.substring(2, value.length() - 1);
            int separator = content.indexOf(':');
            if (separator < 0) {
                String envValue = System.getenv(content);
                return envValue == null || envValue.isBlank() ? fallback : envValue;
            }

            String envKey = content.substring(0, separator);
            String defaultValue = content.substring(separator + 1);
            String envValue = System.getenv(envKey);
            return envValue == null || envValue.isBlank() ? defaultValue : envValue;
        }
    }
}
