package sink.writer;

import model.AisEvent;
import org.apache.flink.api.connector.sink2.SinkWriter;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class RedisVesselWriter implements SinkWriter<AisEvent> {

    private static final int MAX_BUFFER_VESSELS = 1_000;
    private static final long FLUSH_INTERVAL_MS = 200L;
    private static final int LIVE_TTL_SECONDS = 900;

    private final JedisPool jedisPool;
    private final Map<Integer, AisEvent> dynamicBuffer = new HashMap<>();
    private final Map<Integer, AisEvent> staticBuffer = new HashMap<>();
    private long lastFlushMs = System.currentTimeMillis();

    public RedisVesselWriter(String host, int port) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(4);
        this.jedisPool = new JedisPool(poolConfig, host, port, 2000);
    }
    @Override
    public void write(AisEvent aisEvent, Context context) throws IOException, InterruptedException {
        if (aisEvent.isStatic) {
            staticBuffer.put(aisEvent.mmsi, aisEvent);
        } else if (aisEvent.lat != null && aisEvent.lon != null) {
            dynamicBuffer.put(aisEvent.mmsi, aisEvent);
        }

        long now = System.currentTimeMillis();
        if (dynamicBuffer.size() >= MAX_BUFFER_VESSELS || (now - lastFlushMs) >= FLUSH_INTERVAL_MS) {
            flushBuffer();
        }
    }

    @Override
    public void flush(boolean b) throws IOException, InterruptedException {
        flushBuffer();
    }

    @Override
    public void close() throws Exception {
        flushBuffer();
        jedisPool.close();
    }

    private void flushBuffer() {
        if (dynamicBuffer.isEmpty() && staticBuffer.isEmpty()) {
            lastFlushMs = System.currentTimeMillis();
            return;
        }

        try (Jedis jedis = jedisPool.getResource()) {
            Pipeline pipeline = jedis.pipelined();

            for (AisEvent stat : staticBuffer.values()) {
                String key = "vessel:live:" + stat.mmsi;
                pipeline.hset(key, "mmsi", String.valueOf(stat.mmsi));
                if (stat.shipName != null && !stat.shipName.isBlank()) {
                    pipeline.hset(key, "shipName", stat.shipName);
                }
                pipeline.hset(key, "shipType", String.valueOf(stat.shipType));
                pipeline.hset(key, "imo", String.valueOf(stat.imo));
                pipeline.hset(key, "length", String.valueOf(stat.lengthMeters));
                pipeline.hset(key, "width", String.valueOf(stat.widthMeters));
                pipeline.expire(key, LIVE_TTL_SECONDS);
            }

            for (AisEvent pos : dynamicBuffer.values()) {
                String key = "vessel:live:" + pos.mmsi;
                pipeline.hset(key, "mmsi", String.valueOf(pos.mmsi));
                pipeline.hset(key, "lat", String.valueOf(pos.lat));
                pipeline.hset(key, "lon", String.valueOf(pos.lon));
                pipeline.hset(key, "sog", pos.sog != null ? String.valueOf(pos.sog) : "0");
                pipeline.hset(key, "cog", pos.cog != null ? String.valueOf(pos.cog) : "0");
                pipeline.hset(key, "heading", pos.heading != null ? String.valueOf(pos.heading) : "-1");
                pipeline.hset(key, "navStatus", String.valueOf(pos.navStatus));
                pipeline.hset(key, "eventTime", String.valueOf(pos.eventTime));
                pipeline.expire(key, LIVE_TTL_SECONDS);

                pipeline.geoadd("vessels:geo", pos.lon, pos.lat, String.valueOf(pos.mmsi));
            }

            pipeline.sync();
        } finally {
            dynamicBuffer.clear();
            staticBuffer.clear();
            lastFlushMs = System.currentTimeMillis();
        }
    }
}
