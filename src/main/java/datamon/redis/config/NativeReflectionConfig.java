package datamon.redis.config;


import io.quarkus.runtime.annotations.RegisterForReflection;
import org.apache.commons.pool2.impl.DefaultEvictionPolicy;

/**
 * Reflection registrations required for GraalVM native-image builds.
 *
 * <p>commons-pool2 (used by Jedis connection pools) instantiates its eviction
 * policy reflectively via {@code Class.forName(
 * "org.apache.commons.pool2.impl.DefaultEvictionPolicy")} in
 * {@code BaseGenericObjectPool.setEvictionPolicyClassName()}. Native image
 * removes classes that are only reached through reflection unless they are
 * registered here, which otherwise fails at runtime with
 * {@code ClassNotFoundException: ...DefaultEvictionPolicy}.
 */
@RegisterForReflection(targets = DefaultEvictionPolicy.class)
public class NativeReflectionConfig {
}
