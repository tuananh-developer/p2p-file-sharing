package com.tanh.file_sharing.internet;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Stable v4-shaped identifier shared by both peers for Internet resume. */
final class StableInternetTransferId {
    private StableInternetTransferId() {}

    static String create(String fileName, long size, String sha256) {
        if (fileName == null || size < 0 || sha256 == null || !sha256.matches("(?i)^[0-9a-f]{64}$")) {
            throw new IllegalArgumentException("A valid file name, size and SHA-256 are required.");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            String identity = "p2p-file-sharing-internet-resume-v1\0"
                    + fileName + "\0" + size + "\0" + sha256.toLowerCase();
            byte[] hash = digest.digest(identity.getBytes(StandardCharsets.UTF_8));
            char[] hex = HexFormat.of().formatHex(hash).substring(0, 32).toCharArray();
            hex[12] = '4';
            int variant = Character.digit(hex[16], 16);
            hex[16] = Character.forDigit((variant & 0x3) | 0x8, 16);
            String compact = new String(hex);
            return compact.substring(0, 8) + "-" + compact.substring(8, 12) + "-"
                    + compact.substring(12, 16) + "-" + compact.substring(16, 20) + "-"
                    + compact.substring(20);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by this Java runtime.", error);
        }
    }
}
