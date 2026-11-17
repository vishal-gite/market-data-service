package com.marketdata.migration;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * G1: guards against a repeat of the duplicate-V8 Flyway migration incident, where two
 * independently authored migration files (`V8__adaptive_subscription_selection.sql` and
 * `V8__dhan_historical_instrument_mappings.sql`) were both checked in under the same
 * version number. Flyway treats version as a unique key across all versioned migrations;
 * a collision fails application startup (or, worse, silently skips one migration
 * depending on resolver ordering). This test fails the build immediately if a future
 * contribution reintroduces a duplicate version instead of surfacing only at
 * application-startup time against a real database.
 */
class FlywayMigrationVersionUniquenessTest {

    private static final Pattern VERSIONED_MIGRATION_NAME =
            Pattern.compile("V(\\d+(?:_\\d+)*)__.+\\.sql");

    @Test
    void migrationVersionsAreUnique() throws IOException {
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
        Resource[] resources = resolver.getResources("classpath*:db/migration/V*.sql");
        assertThat(resources).isNotEmpty();

        Map<String, String> versionToFilename = new HashMap<>();
        for (Resource resource : resources) {
            String filename = resource.getFilename();
            assertThat(filename).isNotNull();
            Matcher matcher = VERSIONED_MIGRATION_NAME.matcher(filename);
            assertThat(matcher.matches())
                    .as("Migration file name must match Flyway's V<version>__<description>.sql convention: %s", filename)
                    .isTrue();
            String normalizedVersion = matcher.group(1).replace('_', '.');
            String previousOwner = versionToFilename.putIfAbsent(normalizedVersion, filename);
            assertThat(previousOwner)
                    .as(
                            "Flyway migration version %s is used by both '%s' and '%s'. Each versioned"
                                    + " migration must have a unique version; renumber one of them.",
                            normalizedVersion, previousOwner, filename)
                    .isNull();
        }
    }
}
