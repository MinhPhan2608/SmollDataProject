package util;

import constant.DomainConstant;

public final class GeoMath {
    private GeoMath() {}

    public static double haversineMeters(double lat1, double lon1, double lat2, double lon2) {
        final double R = 6_371_000.0;
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dLat / 2.0) * Math.sin(dLat / 2.0)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLon / 2.0) * Math.sin(dLon / 2.0);
        double c = 2.0 * Math.atan2(Math.sqrt(a), Math.sqrt(1.0 - a));
        return R * c;
    }

    public static double haversineNm(double lat1, double lon1, double lat2, double lon2) {
        return haversineMeters(lat1, lon1, lat2, lon2) / DomainConstant.METERS_PER_NM;
    }

    public static double angleDiffDegrees(double a, double b) {
        double diff = Math.abs(a - b) % 360.0;
        return diff > 180.0 ? 360.0 - diff : diff;
    }

    public static boolean isOutsideTerritorialSea(double lat, double lon) {
        double distFromCoastNm = haversineNm(lat, DomainConstant.VIETNAM_COAST_LON, lat, lon);
        return lon > DomainConstant.VIETNAM_COAST_LON && distFromCoastNm > 12.0;
    }

    public static boolean isNearSensitiveBoundary(double lat, double lon) {
        double distToEezNm = haversineNm(lat, lon, lat, DomainConstant.EEZ_LON_BOUNDARY);
        return distToEezNm <= 5.0;
    }

    public static double[] deadReckoning(double lat, double lon, double sogKnots, double cogDeg, double elapsedSec) {
        double distanceNm = sogKnots * (elapsedSec / 3600.0);
        double rad = Math.toRadians(cogDeg);
        double predLat = lat + (distanceNm * Math.cos(rad)) / 60.0;
        double predLon = lon + (distanceNm * Math.sin(rad)) / (60.0 * Math.cos(Math.toRadians(lat)));
        return new double[]{predLat, predLon};
    }
}