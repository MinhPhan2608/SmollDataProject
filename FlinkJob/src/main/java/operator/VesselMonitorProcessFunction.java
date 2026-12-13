package operator;

import enumeration.AlertType;
import enumeration.SubType;
import model.AisEvent;
import model.MaritimeAlert;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import util.GeoMath;

public class VesselMonitorProcessFunction extends KeyedProcessFunction<Integer, AisEvent, MaritimeAlert> {
    public static class LastPosition {
        public double lat;
        public double lon;
        public double sog;
        public double cog;
        public int navStatus;
        public long eventTime;

        public LastPosition() {}
    }

    private static final long BUFFER_TIME = 15000L;

    private transient ValueState<AisEvent> staticInfoState;
    private transient ValueState<LastPosition> lastPosState;
    private transient ValueState<Long> darkTimerState;

    @Override
    public void open(OpenContext openContext) {
        staticInfoState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("vessel-static-info", AisEvent.class));
        lastPosState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("vessel-last-pos", LastPosition.class));
        darkTimerState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("vessel-dark-timer", Long.class));
    }

    @Override
    public void processElement(AisEvent event, KeyedProcessFunction<Integer, AisEvent, MaritimeAlert>.Context context, Collector<MaritimeAlert> collector) throws Exception {
        if (event.isStatic) {
            staticInfoState.update(event);
            return;
        }

        LastPosition prev = lastPosState.value();
        if (prev != null && event.eventTime <= prev.eventTime) {
            return;
        }

        AisEvent staticInfo = staticInfoState.value();
        String shipName = (staticInfo != null) ? staticInfo.shipName : null;

        gnssSpoofingCheck(prev, event, collector, shipName);

        Long oldTimer = darkTimerState.value();
        if (oldTimer != null) {
            context.timerService().deleteEventTimeTimer(oldTimer);
        }

        long tStandardMs = computeStandardIntervalMs(event);
        long newDeadline = event.eventTime + (4L * tStandardMs) + BUFFER_TIME;

        context.timerService().registerEventTimeTimer(newDeadline);
        darkTimerState.update(newDeadline);

        LastPosition current = new LastPosition();
        current.lat = event.lat;
        current.lon = event.lon;
        current.sog = (event.sog != null) ? event.sog : 0.0;
        current.cog = (event.cog != null) ? event.cog : 0.0;
        current.navStatus = event.navStatus;
        current.eventTime = event.eventTime;
        lastPosState.update(current);
    }

    @Override
    public void onTimer(long timestamp, KeyedProcessFunction<Integer, AisEvent, MaritimeAlert>.OnTimerContext ctx, Collector<MaritimeAlert> out) throws Exception {
        LastPosition last = lastPosState.value();
        if (last == null) return;

        if (GeoMath.isNearSensitiveBoundary(last.lat, last.lon)) {
            double elapsedSec = (timestamp - last.eventTime) / 1000.0;
            double[] predicted = GeoMath.deadReckoning(last.lat, last.lon, last.sog, last.cog, elapsedSec);

            double uncertaintyRadiusNm = 20.0 * (elapsedSec / 3600.0);

            AisEvent staticInfo = staticInfoState.value();
            String shipName = (staticInfo != null) ? staticInfo.shipName : null;

            out.collect(buildAlert(
                    AlertType.GOING_DARK, SubType.EEZ_DARK, ctx.getCurrentKey(), null, shipName,
                    last.lat, last.lon, timestamp,
                    String.format("Lost track since %.0fs near EEZ boundary | Last coordinates=(%.5f, %.5f) | Interpolation DR=(%.5f, %.5f), R_max=%.2f NM",
                            elapsedSec, last.lat, last.lon, predicted[0], predicted[1], uncertaintyRadiusNm)
            ));
        }

        darkTimerState.clear();
    }

    private void gnssSpoofingCheck(LastPosition prev, AisEvent event, Collector<MaritimeAlert> out, String shipName){
        if (prev != null) {
            double dtSec = (event.eventTime - prev.eventTime) / 1000.0;
            double distNm = GeoMath.haversineNm(prev.lat, prev.lon, event.lat, event.lon);

            // Condition 1a: Calculated Haversine velocity > 65 knots (Teleportation)
            if (dtSec > 0.5) {
                double actualSpeedKnots = distNm / (dtSec / 3600.0);
                if (actualSpeedKnots > 65.0) {
                    out.collect(buildAlert(
                            AlertType.SPOOFING, SubType.TELEPORTATION, event.mmsi, null, shipName,
                            event.lat, event.lon, event.eventTime,
                            String.format("Actual velocity=%.1f knots (jump %.2f NM in %.1fs)",
                                    actualSpeedKnots, distNm, dtSec)
                    ));
                }
            }

            // Condition 1b: pinned coordinate while SOG > 2 knots (Pinned Coordinates)
            if (dtSec >= 5.0
                    && Double.compare(prev.lat, event.lat) == 0
                    && Double.compare(prev.lon, event.lon) == 0
                    && event.sog != null && event.sog > 2.0) {
                out.collect(buildAlert(
                        AlertType.SPOOFING, SubType.PINNED_COORDINATES, event.mmsi, null, shipName,
                        event.lat, event.lon, event.eventTime,
                        String.format("Pinned coordinate (%.6f, %.6f) in %.0fs but while SOG=%.1f knots",
                                event.lat, event.lon, dtSec, event.sog)
                ));
            }

            // Condition 1c: Impossible Deflection angle |COG - Heading| (> 45 degree while v > 5 knots)
            if (event.sog != null && event.sog > 5.0 && event.cog != null && event.heading != null) {
                double angleDiff = GeoMath.angleDiffDegrees(event.cog, event.heading);
                if (angleDiff > 45.0) {
                    out.collect(buildAlert(
                            AlertType.SPOOFING, SubType.COG_HEADING_MISMATCH, event.mmsi, null, shipName,
                            event.lat, event.lon, event.eventTime,
                            String.format("Impossible Deflection angle: COG=%.1f°, Heading=%d° ( %.1f° at SOG=%.1f kt)",
                                    event.cog, event.heading, angleDiff, event.sog)
                    ));
                }
            }
        }
    }

    private long computeStandardIntervalMs(AisEvent e) {
        double sog = (e.sog != null) ? e.sog : 0.0;
        boolean isTurning = (e.rot != null && Math.abs(e.rot) > 5);

        if ((e.navStatus == 1 || e.navStatus == 5) && sog <= 3.0) {
            return 180_000L;
        }
        if (sog > 23.0) {
            return 2_000L;
        }
        if (sog > 14.0) {
            return isTurning ? 2_000L : 6_000L;
        }
        if (sog > 0.5) {
            return isTurning ? 3_330L : 10_000L;
        }
        return 180_000L;
    }

    private MaritimeAlert buildAlert(AlertType type, SubType subType, int mmsi, Integer partner,
                                     String name, double lat, double lon, long time, String details) {
        return MaritimeAlert.builder()
                .alertType(type)
                .subType(subType)
                .mmsiPrimary(mmsi)
                .mmsiPartner(partner)
                .shipName(name)
                .lat(lat)
                .lon(lon)
                .eventTime(time)
                .details(details)
                .build();
    }
}
