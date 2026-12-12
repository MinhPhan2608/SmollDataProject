package decoder;

import dto.BitReader;
import dto.DecodedAisMessage;
import dto.PositionReport;
import dto.StaticVoyageData;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;

public class AisDecoder {
    private record FragmentKey(String talker, String channel, int seqId, int totalParts) {}

    private static final class FragmentBuffer {
        final String[] parts;
        int receivedCount = 0;
        int tailFillBits = 0;

        FragmentBuffer(int totalParts) {
            this.parts = new String[totalParts];
        }
    }

    private final Map<FragmentKey, FragmentBuffer> multiPartMap = new HashMap<>();

    public Optional<DecodedAisMessage> decodeLine(String rawLine) {
        if (rawLine == null) return Optional.empty();
        String line = rawLine.trim();

        int start = line.indexOf('!');
        int star = line.lastIndexOf('*');
        if (start == -1 || star <= start || line.length() < star + 3) return Optional.empty();

        String body = line.substring(start + 1, star);
        String expectedHex = line.substring(star + 1, star + 3);
        if (!verifyChecksum(body, expectedHex)) return Optional.empty();

        String[] fields = body.split(",", -1);
        if (fields.length != 7 || !fields[0].endsWith("VDM")) return Optional.empty();

        Integer totalParts = tryParseInt(fields[1]);
        Integer partNum = tryParseInt(fields[2]);
        Integer fillBits = tryParseInt(fields[6]);
        if (totalParts == null || partNum == null || fillBits == null) return Optional.empty();
        if (totalParts < 1 || partNum < 1 || partNum > totalParts) return Optional.empty();
        if (fillBits < 0 || fillBits > 5) return Optional.empty();

        String payload = fields[5];
        if (totalParts == 1) {
            return decodePayload(payload, fillBits);
        }

        Integer seqId = tryParseInt(fields[3]);
        if (seqId == null) return Optional.empty();

        String channel = fields[4].isEmpty() ? "NONE" : fields[4];
        FragmentKey key = new FragmentKey(fields[0], channel, seqId, totalParts);
        FragmentBuffer buffer = multiPartMap.computeIfAbsent(key, k -> new FragmentBuffer(totalParts));

        int idx = partNum - 1;
        if (buffer.parts[idx] == null) {
            buffer.parts[idx] = payload;
            buffer.receivedCount++;
        }
        if (partNum.equals(totalParts)) {
            buffer.tailFillBits = fillBits;
        }

        if (buffer.receivedCount == totalParts) {
            multiPartMap.remove(key);
            String fullPayload = String.join("", buffer.parts);
            return decodePayload(fullPayload, buffer.tailFillBits);
        }
        return Optional.empty();
    }

    private Optional<DecodedAisMessage> decodePayload(String payload, int fillBits) {
        try {
            BitReader reader = new BitReader(payload, fillBits);
            if (reader.totalBits() < 6) return Optional.empty();

            int msgType = (int) reader.readUnsigned(0, 6);
            return switch (msgType) {
                case 1, 2, 3 -> decodeType123(msgType, reader);
                case 5 -> decodeType5(reader);
                default -> Optional.empty();
            };
        } catch (RuntimeException ex) {
            return Optional.empty();
        }
    }

    private Optional<DecodedAisMessage> decodeType123(int msgType, BitReader r) {
        if (r.totalBits() < 168) return Optional.empty();

        int mmsi = (int) r.readUnsigned(8, 30);
        int navStatus = (int) r.readUnsigned(38, 4);

        int rawRot = (int) r.readSigned(42, 8);
        Integer rot = (rawRot == -128) ? null : rawRot;

        int rawSog = (int) r.readUnsigned(50, 10);
        Double sog = (rawSog == 1023) ? null : (rawSog / 10.0);

        boolean accuracy = r.readUnsigned(60, 1) == 1;

        long rawLon = r.readSigned(61, 28);
        Double lon = (rawLon == 108600000L) ? null : (rawLon / 600000.0);

        long rawLat = r.readSigned(89, 27);
        Double lat = (rawLat == 54600000L) ? null : (rawLat / 600000.0);

        int rawCog = (int) r.readUnsigned(116, 12);
        Double cog = (rawCog == 3600) ? null : (rawCog / 10.0);

        int rawHeading = (int) r.readUnsigned(128, 9);
        Integer heading = (rawHeading == 511) ? null : rawHeading;

        int utcSec = (int) r.readUnsigned(137, 6);

        return Optional.of(new PositionReport(
                msgType, mmsi, navStatus, rot, sog, accuracy, lon, lat, cog, heading, utcSec
        ));
    }

    private Optional<DecodedAisMessage> decodeType5(BitReader r) {
        if (r.totalBits() < 424) return Optional.empty();

        int mmsi = (int) r.readUnsigned(8, 30);
        int imo = (int) r.readUnsigned(40, 30);
        String callSign = r.readString(70, 42);
        String shipName = r.readString(112, 120);
        int shipType = (int) r.readUnsigned(232, 8);
        int dimBow = (int) r.readUnsigned(240, 9);
        int dimStern = (int) r.readUnsigned(249, 9);
        int dimPort = (int) r.readUnsigned(258, 6);
        int dimStarboard = (int) r.readUnsigned(264, 6);
        double draught = r.readUnsigned(294, 8) / 10.0;
        String destination = r.readString(302, 120);

        return Optional.of(new StaticVoyageData(
                5, mmsi, imo, callSign, shipName, shipType,
                dimBow, dimStern, dimPort, dimStarboard, draught, destination
        ));
    }

    private boolean verifyChecksum(String body, String expectedHex) {
        byte crc = 0;
        for (byte b : body.getBytes(StandardCharsets.US_ASCII)) {
            crc ^= b;
        }
        String actual = HexFormat.of().withUpperCase().toHexDigits(crc);
        return actual.equalsIgnoreCase(expectedHex);
    }

    private Integer tryParseInt(String s) {
        if (s == null || s.isEmpty()) return null;
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException ex) {
            return null;
        }
    }
}
