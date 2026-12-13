package model;

import enumeration.AlertType;
import enumeration.SubType;
import lombok.AllArgsConstructor;
import lombok.Builder;

import java.time.Instant;

@Builder
@AllArgsConstructor
public class MaritimeAlert {
    public AlertType alertType;
    public SubType subType;
    public int mmsiPrimary;
    public Integer mmsiPartner;
    public String shipName;
    public double lat;
    public double lon;
    public long eventTime;
    public String details;

    public MaritimeAlert() {}

    @Override
    public String toString() {
        return String.format("[%s | %s] Time=%s | MMSI=%d%s (%s) | Pos=(%.5f, %.5f) | %s",
                alertType.toString(), subType.toString(), Instant.ofEpochMilli(eventTime),
                mmsiPrimary, (mmsiPartner != null ? " & " + mmsiPartner : ""),
                (shipName != null ? shipName : "UNKNOWN"), lat, lon, details);
    }
}
