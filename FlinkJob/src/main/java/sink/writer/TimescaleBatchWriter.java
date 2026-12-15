package sink.writer;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import model.AisEvent;
import org.apache.flink.api.connector.sink2.SinkWriter;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TimescaleBatchWriter implements SinkWriter<AisEvent> {
    private static final int BATCH_SIZE = 1_000;
    private static final long FLUSH_INTERVAL_MS = 500L;

    private static volatile HikariDataSource sharedDataSource;

    private final List<AisEvent> positionBatch = new ArrayList<>(BATCH_SIZE);
    private final Map<Integer, AisEvent> staticBatch = new HashMap<>();
    private long lastFlushMs = System.currentTimeMillis();

    public TimescaleBatchWriter(String jdbcUrl, String username, String password) {
        initPoolIfNeeded(jdbcUrl, username, password);
    }

    private static void initPoolIfNeeded(String jdbcUrl, String username, String password) {
        if (sharedDataSource == null) {
            synchronized (TimescaleBatchWriter.class) {
                if (sharedDataSource == null) {
                    HikariConfig config = new HikariConfig();
                    config.setDriverClassName("org.postgresql.Driver");
                    config.setJdbcUrl(jdbcUrl);
                    config.setUsername(username);
                    config.setPassword(password);
                    config.setMaximumPoolSize(8);
                    config.setMinimumIdle(2);
                    config.setConnectionTimeout(5000);
                    sharedDataSource = new HikariDataSource(config);
                }
            }
        }
    }

    @Override
    public void write(AisEvent event, Context context) throws IOException {
        if (event.isStatic) {
            staticBatch.put(event.mmsi, event);
        } else if (event.lat != null && event.lon != null) {
            positionBatch.add(event);
        }

        long now = System.currentTimeMillis();
        if (positionBatch.size() >= BATCH_SIZE || (now - lastFlushMs) >= FLUSH_INTERVAL_MS) {
            flushBatches();
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
        flushBatches();
    }

    private void flushBatches() throws IOException {
        if (positionBatch.isEmpty() && staticBatch.isEmpty()) {
            lastFlushMs = System.currentTimeMillis();
            return;
        }

        try (Connection conn = sharedDataSource.getConnection()) {
            conn.setAutoCommit(false);

            // 1. Batch Insert coordinates history to Hypertable vessel_positions
            if (!positionBatch.isEmpty()) {
                String sqlPos = """
                        INSERT INTO vessel_positions
                            (time, mmsi, nav_status, sog, cog, heading, rot, lon, lat, source)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """;
                try (PreparedStatement ps = conn.prepareStatement(sqlPos)) {
                    for (AisEvent e : positionBatch) {
                        ps.setTimestamp(1, new Timestamp(e.eventTime));
                        ps.setInt(2, e.mmsi);
                        ps.setShort(3, (short) e.navStatus);
                        if (e.sog != null) ps.setFloat(4, e.sog.floatValue());
                        else ps.setNull(4, Types.REAL);
                        if (e.cog != null) ps.setFloat(5, e.cog.floatValue());
                        else ps.setNull(5, Types.REAL);
                        if (e.heading != null) ps.setShort(6, e.heading.shortValue());
                        else ps.setNull(6, Types.SMALLINT);
                        if (e.rot != null) ps.setShort(7, e.rot.shortValue());
                        else ps.setNull(7, Types.SMALLINT);
                        ps.setDouble(8, e.lon);
                        ps.setDouble(9, e.lat);
                        ps.setString(10, "TERRESTRIAL");
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            }

            // 2. Batch Upsert static info to vessel_static
            if (!staticBatch.isEmpty()) {
                String sqlStatic = """
                        INSERT INTO vessel_static (mmsi, imo, ship_name, ship_type, draught, updated_at)
                        VALUES (?, ?, ?, ?, ?, NOW())
                        ON CONFLICT (mmsi) DO UPDATE SET
                            imo = EXCLUDED.imo,
                            ship_name = COALESCE(NULLIF(EXCLUDED.ship_name, ''), vessel_static.ship_name),
                            ship_type = EXCLUDED.ship_type,
                            draught = EXCLUDED.draught,
                            updated_at = NOW()
                        """;
                try (PreparedStatement ps = conn.prepareStatement(sqlStatic)) {
                    for (AisEvent s : staticBatch.values()) {
                        ps.setInt(1, s.mmsi);
                        ps.setInt(2, s.imo);
                        ps.setString(3, s.shipName);
                        ps.setShort(4, (short) s.shipType);
                        ps.setFloat(5, (float) s.draught);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            }

            conn.commit();
        } catch (SQLException ex) {
            throw new IOException("Failed to flush batch to TimescaleDB", ex);
        } finally {
            positionBatch.clear();
            staticBatch.clear();
            lastFlushMs = System.currentTimeMillis();
        }
    }

    @Override
    public void close() throws Exception {
        flushBatches();
    }
}