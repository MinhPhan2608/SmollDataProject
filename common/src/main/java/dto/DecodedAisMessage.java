package dto;

public sealed interface DecodedAisMessage permits PositionReport, StaticVoyageData {
    int messageType();
    int mmsi();
}
