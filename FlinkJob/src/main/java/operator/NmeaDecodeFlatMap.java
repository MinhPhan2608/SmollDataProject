package operator;

import decoder.AisDecoder;
import dto.DecodedAisMessage;
import dto.PositionReport;
import dto.StaticVoyageData;
import model.AisEvent;
import model.RawNmeaRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

import java.util.Optional;

public class NmeaDecodeFlatMap extends RichFlatMapFunction<RawNmeaRecord, AisEvent> {
    private transient AisDecoder decoder;

    @Override
    public void open(OpenContext openContext) {
        this.decoder = new AisDecoder();
    }

    @Override
    public void flatMap(RawNmeaRecord raw, Collector<AisEvent> collector) throws Exception {
        Optional<DecodedAisMessage> decodedOpt = decoder.decodeLine(raw.nmeaLine);
        if (decodedOpt.isEmpty()) return;

        DecodedAisMessage msg = decodedOpt.get();
        AisEvent event = new AisEvent();
        event.messageType = msg.messageType();
        event.mmsi = msg.mmsi();

        if (msg instanceof PositionReport pos) {

            if (pos.latitude() == null || pos.longitude() == null) return;

            event.isStatic = false;
            event.navStatus = pos.navStatus();
            event.rot = pos.rot();
            event.sog = pos.sogKnots();
            event.lon = pos.longitude();
            event.lat = pos.latitude();
            event.cog = pos.cogDegrees();
            event.heading = pos.trueHeading();
            event.eventTime = reconstructEventTime(raw.kafkaTimestamp, pos.utcSecond());
            collector.collect(event);

        } else if (msg instanceof StaticVoyageData stat) {
            event.isStatic = true;
            event.imo = stat.imo();
            event.shipName = stat.shipName();
            event.shipType = stat.shipType();
            event.lengthMeters = stat.dimBow() + stat.dimStern();
            event.widthMeters = stat.dimPort() + stat.dimStarboard();
            event.draught = stat.draughtMeters();
            event.eventTime = raw.kafkaTimestamp;
            collector.collect(event);
        }
    }

    private long reconstructEventTime(long kafkaTsMillis, int aisUtcSecond) {
        if (aisUtcSecond < 0 || aisUtcSecond >= 60) return kafkaTsMillis;
        long minuteBase = (kafkaTsMillis / 60_000L) * 60_000L;
        long candidate = minuteBase + (aisUtcSecond * 1000L);
        if (candidate - kafkaTsMillis > 30_000L) {
            candidate -= 60_000L;
        } else if (kafkaTsMillis - candidate > 30_000L) {
            candidate += 60_000L;
        }
        return candidate;
    }
}