package io.github.ithamal.queue.support.redis;

import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author: ken.lin
 * @since: 2023-09-26 15:17
 */
public class RedisSerializerFactory {

    private final static ConcurrentHashMap<String, RedisSerializer<?>> serializerMap = new ConcurrentHashMap<>();

    private static final Set<String> ALLOWED_SERIALIZERS = new HashSet<>(Arrays.asList("string", "json"));

    public static RedisSerializer getSerializer(String name) {
        return serializerMap.computeIfAbsent(name, key -> {
            if (name.equals("string")) {
                return new StringRedisSerializer();
            }
            if (name.equals("json")) {
                return new GenericJackson2JsonRedisSerializer();
            }
            if (!ALLOWED_SERIALIZERS.contains(name)) {
                throw new IllegalArgumentException(
                    "Unsupported serializer '" + name + "'. Allowed values: " + ALLOWED_SERIALIZERS);
            }
            throw new IllegalArgumentException("Unsupported serializer '" + name + "'");
        });
    }
}
