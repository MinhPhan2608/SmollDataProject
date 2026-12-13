package model;

public class AisEvent {
    public boolean isStatic;
    public int messageType;
    public int mmsi;
    public long eventTime;

    public int navStatus;
    public Integer rot;
    public Double sog;
    public Double lon;
    public Double lat;
    public Double cog;
    public Integer heading;

    public int imo;
    public String shipName;
    public int shipType;
    public int lengthMeters;
    public int widthMeters;
    public double draught;

    public AisEvent() {}
}
