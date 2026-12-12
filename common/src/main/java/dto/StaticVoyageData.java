package dto;

public record StaticVoyageData(
        int messageType,
        int mmsi,
        int imo,
        String callSign,
        String shipName,
        int shipType,
        int dimBow,
        int dimStern,
        int dimPort,
        int dimStarboard,
        double draughtMeters,
        String destination
) implements DecodedAisMessage {}
