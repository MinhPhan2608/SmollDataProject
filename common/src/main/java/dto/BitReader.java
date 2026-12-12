package dto;

public class BitReader {
    private final byte[] sixBitValues;
    private final int totalBits;

    public BitReader(String armoredPayload, int fillBits) {
        int len = armoredPayload.length();
        this.sixBitValues = new byte[len];
        for (int i = 0; i < len; i++) {
            int v = armoredPayload.charAt(i) - 48;
            if (v > 40) v -= 8;
            if (v < 0 || v > 63) {
                throw new IllegalArgumentException("Invalid AIS 6-bit char: " + armoredPayload.charAt(i));
            }
            this.sixBitValues[i] = (byte) v;
        }
        this.totalBits = Math.max(0, len * 6 - fillBits);
    }

    public int totalBits() {
        return totalBits;
    }

    public long readUnsigned(int startBit, int length) {
        if (startBit < 0 || length < 0 || startBit + length > totalBits) {
            throw new IndexOutOfBoundsException(String.format("Range [%d, %d) exceeds totalBits=%d", startBit, startBit + length, totalBits));
        }
        long result = 0;
        for (int i = 0; i < length; i++) {
            int bitPos = startBit + i;
            int charIdx = bitPos / 6;
            int bitInChar = 5 - (bitPos % 6);
            int bit = (sixBitValues[charIdx] >>> bitInChar) & 1;
            result = (result << 1) | bit;
        }
        return result;
    }

    public long readSigned(int startBit, int length) {
        long val = readUnsigned(startBit, length);
        long signBit = 1L << (length - 1);
        if ((val & signBit) != 0) {
            val -= (1L << length);
        }
        return val;
    }

    public String readString(int startBit, int length) {
        int numChars = length / 6;
        StringBuilder sb = new StringBuilder(numChars);
        for (int i = 0; i < numChars; i++) {
            int val = (int) readUnsigned(startBit + i * 6, 6);
            char c = (val < 32) ? (char) (val + 64) : (char) val;
            sb.append(c);
        }
        int end = sb.length();
        while (end > 0 && (sb.charAt(end - 1) == '@' || sb.charAt(end - 1) == ' ')) {
            end--;
        }
        return sb.substring(0, end).trim();
    }
}