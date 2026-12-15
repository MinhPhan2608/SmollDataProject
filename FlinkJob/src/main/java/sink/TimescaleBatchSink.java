package sink;

import model.AisEvent;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import sink.writer.TimescaleBatchWriter;

public class TimescaleBatchSink implements Sink<AisEvent> {
    private final String jdbcUrl;
    private final String username;
    private final String password;

    public TimescaleBatchSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public SinkWriter<AisEvent> createWriter(WriterInitContext context) {
        return new TimescaleBatchWriter(jdbcUrl, username, password);
    }
}
