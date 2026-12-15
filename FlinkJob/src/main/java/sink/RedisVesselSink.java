package sink;

import model.AisEvent;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import sink.writer.RedisVesselWriter;

import java.io.IOException;

public class RedisVesselSink implements Sink<AisEvent> {
    private final String redisHost;
    private final int redisPort;

    public RedisVesselSink(String redisHost, int redisPort) {
        this.redisHost = redisHost;
        this.redisPort = redisPort;
    }


    @Override
    public SinkWriter<AisEvent> createWriter(WriterInitContext writerInitContext) throws IOException {
        return new RedisVesselWriter(redisHost, redisPort);
    }

}
