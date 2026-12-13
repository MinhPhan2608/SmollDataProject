
import constant.KafkaConfigConstant;
import model.AisEvent;
import model.MaritimeAlert;
import model.RawNmeaRecord;
import operator.H3SpatialExpandFlatMap;
import operator.NmeaDecodeFlatMap;
import operator.StsDetectionProcessFunction;
import operator.VesselMonitorProcessFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class MaritimeAnomalyJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<RawNmeaRecord> kafkaSource = KafkaSource.<RawNmeaRecord>builder()
                .setBootstrapServers(KafkaConfigConstant.BOOTSTRAP_SERVERS)
                .setTopics(KafkaConfigConstant.TOPIC_RAW_NMEA)
                .setGroupId(KafkaConfigConstant.CONSUMER_GROUP_ID)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new KafkaRecordDeserializationSchema<RawNmeaRecord>() {
                    @Override
                    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<RawNmeaRecord> out) {
                        if (record.value() != null) {
                            String line = new String(record.value(), StandardCharsets.UTF_8);
                            out.collect(new RawNmeaRecord(line, record.timestamp()));
                        }
                    }

                    @Override
                    public TypeInformation<RawNmeaRecord> getProducedType() {
                        return TypeInformation.of(RawNmeaRecord.class);
                    }
                })
                .build();


        DataStream<AisEvent> aisStream = env
                .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka-AIS-Source")
                .flatMap(new NmeaDecodeFlatMap())
                .name("NMEA-Decoder")
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<AisEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                                .withTimestampAssigner((event, ts) -> event.eventTime)
                                .withIdleness(Duration.ofSeconds(15))
                );

        // 3. A: Spoofing + Going Dark distributed by MMSI
        DataStream<MaritimeAlert> vesselAlerts = aisStream
                .keyBy(event -> event.mmsi)
                .process(new VesselMonitorProcessFunction())
                .name("Algo1-Spoofing-And-Algo2-GoingDark");

        // 4. B: StS with Uber H3 (k=1 ring)
        DataStream<MaritimeAlert> rawStsAlerts = aisStream
                .flatMap(new H3SpatialExpandFlatMap())
                .name("Uber-H3-K1-Ring-Expander")
                .keyBy(cellEvent -> cellEvent.h3CellId)
                .process(new StsDetectionProcessFunction())
                .name("Algo3-STS-Detection");

        // STS deduplication
        DataStream<MaritimeAlert> dedupStsAlerts = rawStsAlerts
                .keyBy(a -> a.mmsiPrimary + ":" + a.mmsiPartner)
                .process(new StsAlertDeduplicator())
                .name("STS-Alert-Deduplicator");

        DataStream<MaritimeAlert> allAlerts = vesselAlerts.union(dedupStsAlerts);
        allAlerts.print("ALERT");

        env.execute("Maritime-AIS-RealTime-Anomaly-Detection");
    }


    public static class StsAlertDeduplicator extends KeyedProcessFunction<String, MaritimeAlert, MaritimeAlert> {
        private transient ValueState<Boolean> seenState;

        @Override
        public void open(OpenContext openContext) {
            StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofMinutes(15)).build();
            ValueStateDescriptor<Boolean> desc = new ValueStateDescriptor<>("sts-dedup", Boolean.class);
            desc.enableTimeToLive(ttlConfig);
            seenState = getRuntimeContext().getState(desc);
        }

        @Override
        public void processElement(MaritimeAlert alert, Context ctx, Collector<MaritimeAlert> out) throws Exception {
            if (seenState.value() == null) {
                seenState.update(true);
                out.collect(alert);
            }
        }
    }
}