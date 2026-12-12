package encoder;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

public final class AisEncoder {
    private AisEncoder() {}

    public static String encodeType1(
            int mmsi, int navStatus, int rot, double sogKnots,
            double lonDeg, double latDeg, double cogDeg, int headingDeg, int utcSec, String channel
    ) {
        BitWriter w = new BitWriter(168);
        w.writeUnsigned(1, 6);                                                  // Type 1
        w.writeUnsigned(0, 2);                                                  // Repeat
        w.writeUnsigned(mmsi, 30);                                              // MMSI
        w.writeUnsigned(navStatus, 4);                                          // Nav status
        w.writeSigned(rot, 8);                                                  // ROT
        w.writeUnsigned(Math.min(1022, (int) Math.round(sogKnots * 10)), 10);   // SOG
        w.writeUnsigned(1, 1);                                                  // Accuracy
        w.writeSigned(Math.round(lonDeg * 600000.0), 28);                       // Lon
        w.writeSigned(Math.round(latDeg * 600000.0), 27);                       // Lat
        w.writeUnsigned((int) Math.round((cogDeg % 360) * 10) % 3600, 12);      // COG
        w.writeUnsigned(headingDeg % 360, 9);                                   // Heading
        w.writeUnsigned(utcSec % 60, 6);                                        // UTC sec
        w.writeUnsigned(0, 25);                                                 // Maneuver + Spare + RAIM + Radio

        String payload = w.toArmoredString();
        return wrapNmea(1, 1, "", channel, payload, 0);
    }

    public static List<String> encodeType5(
            int mmsi, int imo, String callSign, String shipName, int shipType,
            int dimBow, int dimStern, int dimPort, int dimStarboard,
            double draughtMeters, String destination, int seqId, String channel
    ) {
        BitWriter w = new BitWriter(426);
        w.writeUnsigned(5, 6);
        w.writeUnsigned(0, 2);
        w.writeUnsigned(mmsi, 30);
        w.writeUnsigned(0, 2); // AIS version
        w.writeUnsigned(imo, 30);
        w.writeString(callSign, 42);
        w.writeString(shipName, 120);
        w.writeUnsigned(shipType, 8);
        w.writeUnsigned(dimBow, 9);
        w.writeUnsigned(dimStern, 9);
        w.writeUnsigned(dimPort, 6);
        w.writeUnsigned(dimStarboard, 6);
        w.writeUnsigned(1, 4);
        w.writeUnsigned(12, 4);
        w.writeUnsigned(15, 5);
        w.writeUnsigned(8, 5);
        w.writeUnsigned(30, 6);
        w.writeUnsigned(Math.min(255, (int) Math.round(draughtMeters * 10)), 8);
        w.writeString(destination, 120);
        w.writeUnsigned(0, 4);

        String fullPayload = w.toArmoredString();
        String part1 = fullPayload.substring(0, 60);
        String part2 = fullPayload.substring(60);

        String seq = String.valueOf(seqId % 10);
        return List.of(
                wrapNmea(2, 1, seq, channel, part1, 0),
                wrapNmea(2, 2, seq, channel, part2, 2)
        );
    }

    private static String wrapNmea(
            int totalParts, int partNum, String seqId,
            String channel, String payload, int fillBits
    ) {
        String body = String.format("%s,%d,%d,%s,%s,%s,%d",
                "AIVDM", totalParts, partNum, seqId, channel, payload, fillBits);
        byte crc = 0;
        for (byte b : body.getBytes(StandardCharsets.US_ASCII)) {
            crc ^= b;
        }
        String hex = HexFormat.of().withUpperCase().toHexDigits(crc);
        return "!" + body + "*" + hex;
    }

    private static final class BitWriter {
        private final byte[] bits;
        private int cursor = 0;

        BitWriter(int totalBits) {
            this.bits = new byte[totalBits];
        }

        void writeUnsigned(long val, int length) {
            for (int i = length - 1; i >= 0; i--) {
                bits[cursor++] = (byte) ((val >>> i) & 1);
            }
        }

        void writeSigned(long val, int length) {
            writeUnsigned(val, length);
        }

        void writeString(String text, int bitLength) {
            int maxChars = bitLength / 6;
            String upper = (text == null) ? "" : text.toUpperCase();
            for (int i = 0; i < maxChars; i++) {
                int sixBit = 0; // '@' padding
                if (i < upper.length()) {
                    char c = upper.charAt(i);
                    if (c >= 64 && c <= 95) sixBit = c - 64;
                    else if (c >= 32 && c <= 63) sixBit = c;
                }
                writeUnsigned(sixBit, 6);
            }
        }

        String toArmoredString() {
            int numChars = bits.length / 6;
            StringBuilder sb = new StringBuilder(numChars);
            for (int i = 0; i < numChars; i++) {
                int v = 0;
                for (int b = 0; b < 6; b++) {
                    v = (v << 1) | bits[i * 6 + b];
                }
                int ascii = v + 48 + (v > 40 ? 8 : 0);
                sb.append((char) ascii);
            }
            return sb.toString();
        }
    }
}