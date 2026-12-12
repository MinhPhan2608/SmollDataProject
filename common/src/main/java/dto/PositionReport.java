package dto;

public record PositionReport(
        int messageType,
        int mmsi,
        int navStatus,
        Integer rot,
        Double sogKnots,
        boolean highAccuracy,
        Double longitude,
        Double latitude,
        Double cogDegrees,
        Integer trueHeading,
        int utcSecond
) implements DecodedAisMessage {}
