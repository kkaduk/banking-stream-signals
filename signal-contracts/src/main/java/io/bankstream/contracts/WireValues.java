package io.bankstream.contracts;

final class WireValues {
    private WireValues() {}

    static void token(String value, String field, int maxLength) {
        if (value == null || value.isBlank() || value.length() > maxLength
                || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid " + field);
        }
    }

    static void optionalToken(String value, String field, int maxLength) {
        if (value != null) {
            token(value, field, maxLength);
        }
    }

    static void revision(long revision, long eventTime) {
        if (revision < 0 || eventTime <= 0) {
            throw new IllegalArgumentException("Invalid revision or event time");
        }
    }
}
