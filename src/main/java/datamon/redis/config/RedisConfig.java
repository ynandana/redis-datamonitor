package datamon.redis.config;

public class RedisConfig {
    private final String host;
    private final int port;
    private final String username;
    private final String password;
    private final int maxTotal;

    private RedisConfig(String host, int port, String username, String password, int maxTotal) {
        this.host = host;
        this.port = port;
        this.username = username;
        this.password = password;
        this.maxTotal = maxTotal;
    }

    public String getHost() { return host; }
    public int getPort() { return port; }
    public String getUsername() { return username; }
    public String getPassword() { return password; }
    public int getMaxTotal() { return maxTotal; }

    public static RedisConfig fromEnv() {
        // Use System.getProperty with fallback to environment variables
        String host = getConfigValue("redis.host", "localhost");
        int port = Integer.parseInt(getConfigValue("redis.port", "6379"));
        String username = getConfigValue("redis.username", "");
        String password = getConfigValue("redis.password", "");
        int maxTotal = Integer.parseInt(getConfigValue("redis.pool.max-total", "16"));
        
        return new RedisConfig(host, port, username, password, maxTotal);
    }
    
    private static String getConfigValue(String key, String defaultValue) {
        // First check system property
        String value = System.getProperty(key);
        if (value != null && !value.trim().isEmpty()) {
            return value.trim();
        }
        
        // Then check environment variable (convert dots to underscores and uppercase)
        String envKey = key.replace('.', '_').toUpperCase();
        value = System.getenv(envKey);
        if (value != null && !value.trim().isEmpty()) {
            return value.trim();
        }
        
        return defaultValue;
    }
}
