package operator;
import enumeration.AlertType;
import enumeration.SubType;
import model.AisEvent;
import model.MaritimeAlert;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import util.GeoMath;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class StsDetectionProcessFunction extends KeyedProcessFunction<Long, H3SpatialExpandFlatMap.H3CellEvent, MaritimeAlert> {
    private static final double MAX_STS_DISTANCE_METERS = 300.0;
    private static final double MAX_SPEED_DIFF_KNOTS = 1.0;
    private static final long MIN_STS_DURATION_MS = 45L * 60L * 1000L;
    private static final long STALE_VESSEL_MS = 10L * 60L * 1000L;

    private transient MapState<Integer, AisEvent> vesselsInCell;
    private transient MapState<String, Long> pairStartTime;
    private transient MapState<String, Boolean> pairAlerted;

    @Override
    public void open(OpenContext openContext) {
        vesselsInCell = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("h3-vessels", Integer.class, AisEvent.class));
        pairStartTime = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("sts-pair-start", String.class, Long.class));
        pairAlerted = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("sts-pair-alerted", String.class, Boolean.class));
    }

    @Override
    public void processElement(H3SpatialExpandFlatMap.H3CellEvent cellEvent, Context ctx, Collector<MaritimeAlert> out) throws Exception {
        AisEvent current = cellEvent.vessel;
        vesselsInCell.put(current.mmsi, current);

        List<AisEvent> neighbors = new ArrayList<>();
        Iterator<Map.Entry<Integer, AisEvent>> it = vesselsInCell.entries().iterator();
        while (it.hasNext()) {
            Map.Entry<Integer, AisEvent> entry = it.next();
            AisEvent other = entry.getValue();
            if (current.eventTime - other.eventTime > STALE_VESSEL_MS) {
                it.remove();
            } else if (other.mmsi != current.mmsi) {
                neighbors.add(other);
            }
        }

        for (AisEvent other : neighbors) {
            if (Math.abs(current.eventTime - other.eventTime) > 120_000L) continue;

            int mmsiMin = Math.min(current.mmsi, other.mmsi);
            int mmsiMax = Math.max(current.mmsi, other.mmsi);
            String pairKey = mmsiMin + ":" + mmsiMax;

            double distMeters = GeoMath.haversineMeters(current.lat, current.lon, other.lat, other.lon);
            double speedDiff = Math.abs(current.sog - other.sog);

            if (distMeters < MAX_STS_DISTANCE_METERS && speedDiff < MAX_SPEED_DIFF_KNOTS) {
                Long startMs = pairStartTime.get(pairKey);
                long pairTime = Math.max(current.eventTime, other.eventTime);

                if (startMs == null) {
                    pairStartTime.put(pairKey, pairTime);
                } else {
                    long durationMs = pairTime - startMs;
                    Boolean alreadyAlerted = pairAlerted.get(pairKey);

                    if (durationMs >= MIN_STS_DURATION_MS && !Boolean.TRUE.equals(alreadyAlerted)) {
                        pairAlerted.put(pairKey, true);

                        MaritimeAlert alert = new MaritimeAlert();
                        alert.alertType = AlertType.STS_TRANSFER;
                        alert.subType = SubType.STS_PROXIMITY;
                        alert.mmsiPrimary = mmsiMin;
                        alert.mmsiPartner = mmsiMax;
                        alert.lat = current.lat;
                        alert.lon = current.lon;
                        alert.eventTime = pairTime;
                        alert.details = String.format(
                                "STS in %.1f minute(s) | Distance=%.1fm | SOG Diff=%.2f knots (H3=%s)",
                                durationMs / 60_000.0, distMeters, speedDiff, Long.toHexString(ctx.getCurrentKey())
                        );
                        out.collect(alert);
                    }
                }
            } else {
                pairStartTime.remove(pairKey);
                pairAlerted.remove(pairKey);
            }
        }
    }
}
