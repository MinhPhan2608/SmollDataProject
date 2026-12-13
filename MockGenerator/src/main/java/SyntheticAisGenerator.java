import decoder.AisDecoder;
import encoder.AisEncoder;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static constant.DomainConstant.EEZ_LON_BOUNDARY;
import static constant.KafkaConfigConstant.BOOTSTRAP_SERVERS;
import static constant.KafkaConfigConstant.TOPIC_RAW_NMEA;

public class SyntheticAisGenerator {

    private enum Behavior {
        NORMAL,
        GOING_DARK,
        SPOOF_TELEPORT,
        SPOOF_PINNED,
        STS_TRANSFER
    }

    private static final class Vessel {
        final int mmsi;
        final int imo;
        final String name;
        final int shipType;
        final Behavior behavior;
        double lat;
        double lon;
        double sog;
        double cog;
        int heading;
        boolean darkTriggered = false;

        Vessel(int mmsi, int imo, String name, int shipType, Behavior behavior,
               double lat, double lon, double sog, double cog) {
            this.mmsi = mmsi;
            this.imo = imo;
            this.name = name;
            this.shipType = shipType;
            this.behavior = behavior;
            this.lat = lat;
            this.lon = lon;
            this.sog = sog;
            this.cog = cog;
            this.heading = (int) Math.round(cog);
        }
    }

    public static void main(String[] args) throws Exception {
        int totalVessels = args.length > 0 ? Integer.parseInt(args[0]) : 30_000;
        int targetMsgPerSec = args.length > 1 ? Integer.parseInt(args[1]) : 15_000;

        AisDecoder selfTestDecoder = new AisDecoder();
        String testNmea = AisEncoder.encodeType1(574000001, 0, 0, 12.4, 108.5123, 14.2345, 85.0, 86, 30, "A");
        var decoded = selfTestDecoder.decodeLine(testNmea).orElseThrow();
        System.out.println("[Self-Test OK] Decoded: " + decoded);

        List<Vessel> fleet = buildFleet(totalVessels);
        writeGroundTruthManifest(fleet);

        Properties props = getProperties();

        AtomicInteger seqCounter = new AtomicInteger(0);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.printf("Started simulation: %,d vessels | Target: %,d msg/s -> topic '%s'%n",
                    totalVessels, targetMsgPerSec, TOPIC_RAW_NMEA);

            for (Vessel v : fleet) {
                List<String> type5Parts = AisEncoder.encodeType5(
                        v.mmsi, v.imo, "VN" + (v.mmsi % 10000), v.name, v.shipType,
                        120, 30, 12, 12, 8.5, "VUNG TAU", seqCounter.getAndIncrement(), "A"
                );
                for (String part : type5Parts) {
                    producer.send(new ProducerRecord<>(TOPIC_RAW_NMEA, String.valueOf(v.mmsi), part));
                }
            }
            producer.flush();

            long simStartMillis = System.currentTimeMillis();
            int cursor = 0;

            while (true) {
                long tickStart = System.nanoTime();
                long elapsedSec = (System.currentTimeMillis() - simStartMillis) / 1000;
                int utcSec = Instant.now().atZone(java.time.ZoneOffset.UTC).getSecond();

                for (int i = 0; i < 30; i++) {
                    emitVesselUpdate(producer, fleet.get(i), elapsedSec, utcSec, 1.0);
                }

                int normalBudget = Math.max(0, targetMsgPerSec - 30);
                double dtSec = (double) totalVessels / Math.max(1, normalBudget);
                for (int i = 0; i < normalBudget; i++) {
                    Vessel v = fleet.get(cursor);
                    if (cursor >= 30) {
                        emitVesselUpdate(producer, v, elapsedSec, utcSec, dtSec);
                    }
                    cursor = (cursor + 1) % fleet.size();
                }

                long elapsedNanos = System.nanoTime() - tickStart;
                long sleepMillis = 1000L - (elapsedNanos / 1_000_000L);
                if (sleepMillis > 0) {
                    Thread.sleep(sleepMillis);
                }
            }
        }
    }

    private static Properties getProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(64 * 1024));
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        return props;
    }

    private static void emitVesselUpdate(
            KafkaProducer<String, String> producer, Vessel v, long elapsedSec, int utcSec, double dtSec
    ) {
        switch (v.behavior) {
            case GOING_DARK -> {
                if (elapsedSec >= 60) {
                    v.darkTriggered = true;
                    return;
                }
                advancePosition(v, dtSec);
            }
            case SPOOF_TELEPORT -> {
                advancePosition(v, dtSec);

                double emitLon = (elapsedSec % 30 == 0) ? v.lon + 0.30 : v.lon;
                String nmea = AisEncoder.encodeType1(
                        v.mmsi, 0, 0, v.sog, emitLon, v.lat, v.cog, v.heading, utcSec, "A"
                );
                producer.send(new ProducerRecord<>(TOPIC_RAW_NMEA, String.valueOf(v.mmsi), nmea));
                return;
            }
            case SPOOF_PINNED -> {

            }
            case STS_TRANSFER, NORMAL -> advancePosition(v, dtSec);
        }

        String channel = (v.mmsi % 2 == 0) ? "A" : "B";
        String nmea = AisEncoder.encodeType1(
                v.mmsi, 0,
                0, v.sog, v.lon, v.lat, v.cog, v.heading, utcSec, channel
        );
        producer.send(new ProducerRecord<>(TOPIC_RAW_NMEA, String.valueOf(v.mmsi), nmea));
    }

    private static void advancePosition(Vessel v, double dtSec) {
        double distanceNm = v.sog * (dtSec / 3600.0);
        double rad = Math.toRadians(v.cog);
        double dLat = (distanceNm * Math.cos(rad)) / 60.0;
        double dLon = (distanceNm * Math.sin(rad)) / (60.0 * Math.cos(Math.toRadians(v.lat)));
        v.lat += dLat;
        v.lon += dLon;
    }

    private static List<Vessel> buildFleet(int totalVessels) {
        List<Vessel> fleet = new ArrayList<>(totalVessels);
        Random rnd = new Random(42);

        for (int i = 0; i < 10; i++) {
            int mmsi = 574900001 + i;
            fleet.add(new Vessel(
                    mmsi, 9100000 + i, "DARK_VESSEL_" + (i + 1), 30, Behavior.GOING_DARK,
                    10.0 + i * 0.5, EEZ_LON_BOUNDARY - 0.015, 14.0, 90.0
            ));
        }

        for (int i = 0; i < 10; i++) {
            int mmsi = 574900101 + i;
            Behavior b = (i < 5) ? Behavior.SPOOF_TELEPORT : Behavior.SPOOF_PINNED;
            fleet.add(new Vessel(
                    mmsi, 9200000 + i, "SPOOF_VESSEL_" + (i + 1), 70, b,
                    11.0 + i * 0.4, 109.5 + i * 0.1, 13.5, 45.0
            ));
        }

        for (int pair = 0; pair < 5; pair++) {
            double baseLat = 9.5 + pair * 0.8;
            double baseLon = 110.2 + pair * 0.3;
            int mmsiA = 574900201 + pair * 2;
            int mmsiB = 574900202 + pair * 2;
            fleet.add(new Vessel(
                    mmsiA, 9300000 + pair * 2, "STS_MOTHER_" + (pair + 1), 80, Behavior.STS_TRANSFER,
                    baseLat, baseLon, 1.8, 60.0
            ));
            fleet.add(new Vessel(
                    mmsiB, 9300001 + pair * 2, "STS_RECEIVER_" + (pair + 1), 80, Behavior.STS_TRANSFER,
                    baseLat + 0.0011, baseLon, 1.9, 60.5
            ));
        }

        for (int i = fleet.size(); i < totalVessels; i++) {
            int mmsi = 574100000 + i;
            double lat = 8.0 + rnd.nextDouble() * 12.0;
            double lon = 106.0 + rnd.nextDouble() * 8.0;
            double sog = 8.0 + rnd.nextDouble() * 10.0;
            double cog = rnd.nextDouble() * 360.0;
            fleet.add(new Vessel(
                    mmsi, 9400000 + i, "CARGO_" + i, 70, Behavior.NORMAL, lat, lon, sog, cog
            ));
        }
        return fleet;
    }

    private static void writeGroundTruthManifest(List<Vessel> fleet) throws Exception {
        StringBuilder json = new StringBuilder("[\n");
        for (int i = 0; i < 30; i++) {
            Vessel v = fleet.get(i);
            json.append(String.format(
                    "  {\"mmsi\": %d, \"name\": \"%s\", \"scenario\": \"%s\", \"initLat\": %.5f, \"initLon\": %.5f}%s%n",
                    v.mmsi, v.name, v.behavior, v.lat, v.lon, (i < 29 ? "," : "")
            ));
        }
        json.append("]");
        Path out = Path.of("ground_truth_manifest.json");
        Files.writeString(out, json.toString());
        System.out.println("Saved Ground Truth manifest -> " + out.toAbsolutePath());
    }
}
