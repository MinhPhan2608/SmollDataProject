package model;

public class RawNmeaRecord {
    public String nmeaLine;
    public long kafkaTimestamp;

    public RawNmeaRecord() {}
    public RawNmeaRecord(String nmeaLine, long kafkaTimestamp) {
        this.nmeaLine = nmeaLine;
        this.kafkaTimestamp = kafkaTimestamp;
    }
}
