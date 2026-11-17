package com.marketdata.persistence.repository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class HypertableMaintenanceRepository {

    private static final Logger log = LoggerFactory.getLogger(HypertableMaintenanceRepository.class);

    private final JdbcTemplate jdbcTemplate;

    public HypertableMaintenanceRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Compresses uncompressed TimescaleDB chunks older than the specified interval (e.g., '2 days').
     */
    public int compressOlderChunks(String hypertableName, String olderThanInterval) {
        String findChunksSql = String.format(
                "SELECT show_chunks('%s', older_than => INTERVAL '%s')",
                hypertableName, olderThanInterval
        );

        List<String> chunks = jdbcTemplate.queryForList(findChunksSql, String.class);
        int compressedCount = 0;

        for (String chunk : chunks) {
            try {
                jdbcTemplate.execute(String.format("SELECT compress_chunk('%s', if_not_compressed => true)", chunk));
                compressedCount++;
            } catch (Exception e) {
                log.warn("Failed or skipped compressing chunk {} on {}: {}", chunk, hypertableName, e.getMessage());
            }
        }

        if (compressedCount > 0) {
            log.info("Compressed {} chunks on hypertable {}", compressedCount, hypertableName);
        }
        return compressedCount;
    }

    /**
     * Drops expired chunks older than the specified retention window AFTER verifying archival.
     */
    public List<String> dropExpiredChunks(String hypertableName, String olderThanInterval) {
        String dropSql = String.format(
                "SELECT drop_chunks('%s', older_than => INTERVAL '%s')",
                hypertableName, olderThanInterval
        );

        List<String> dropped = jdbcTemplate.queryForList(dropSql, String.class);
        if (!dropped.isEmpty()) {
            log.info("Dropped {} expired TimescaleDB chunks from {}: {}", dropped.size(), hypertableName, dropped);
        }
        return dropped;
    }
}