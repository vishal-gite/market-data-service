package com.marketdata.publishing.schema;

public record SchemaVersion(
        int major,
        int minor,
        int patch
) {
    public boolean isCompatibleWith(SchemaVersion other) {
        // Semantic versioning: Major changes break compatibility
        return this.major == other.major && this.minor >= other.minor;
    }

    @Override
    public String toString() {
        return major + "." + minor + "." + patch;
    }
}