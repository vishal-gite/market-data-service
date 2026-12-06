package com.marketdata.historical.dataset;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link StaleCandlePartitionRepository}. Backs {@code stale_candle_partitions}
 * (migration {@code V23__stale_candle_partitions.sql}) and, for rem-4.5 durable correction-event
 * deduplication against non-consecutive duplicate delivery, {@code
 * stale_candle_partition_correction_events} (migration
 * {@code V26__stale_partition_correction_event_ledger.sql}).
 */
@Repository
public class JdbcStaleCandlePartitionRepository implements StaleCandlePartitionRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcStaleCandlePartitionRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void upsertMarkStale(long instrumentToken, LocalDate tradingDate, String timeframe,
            String correctionEventId) {
        if (correctionEventId == null || correctionEventId.isBlank()) {
            throw new IllegalArgumentException("correctionEventId must not be null/blank");
        }
        // rem-4.5: dedup against the *entire* durable per-key event history (stale_candle_
        // partition_correction_events), not just the single last-seen event id -- this is what
        // makes a non-consecutive redelivery (A, B, A) correctly recognized as a duplicate of the
        // original A, instead of A's redelivery looking "new" merely because it no longer matches
        // whatever B last left behind. The "ins" CTE inserts the event id and returns a row only
        // if it was genuinely new (ON CONFLICT DO NOTHING); the outer INSERT/upsert against
        // stale_candle_partitions only runs at all (it's driven by a SELECT ... WHERE EXISTS) when
        // that happened, making the whole statement a true no-op for any previously-seen event id,
        // regardless of how many other distinct events were processed in between.
        String sql = """
            WITH ins AS (
                INSERT INTO stale_candle_partition_correction_events
                    (instrument_token, trading_date, timeframe, correction_event_id)
                VALUES (:instrumentToken, :tradingDate, :timeframe, :correctionEventId)
                ON CONFLICT DO NOTHING
                RETURNING 1
            )
            INSERT INTO stale_candle_partitions
                (instrument_token, trading_date, timeframe, first_marked_at, last_marked_at,
                 correction_count, status, generation, last_correction_event_id)
            SELECT :instrumentToken, :tradingDate, :timeframe, now(), now(), 1, 'PENDING_REPROCESS', 1,
                   :correctionEventId
            WHERE EXISTS (SELECT 1 FROM ins)
            ON CONFLICT (instrument_token, trading_date, timeframe) DO UPDATE SET
                last_marked_at = now(),
                correction_count = stale_candle_partitions.correction_count + 1,
                generation = stale_candle_partitions.generation + 1,
                last_correction_event_id = :correctionEventId,
                status = CASE WHEN stale_candle_partitions.status = 'REPROCESSING'
                              THEN 'REPROCESSING' ELSE 'PENDING_REPROCESS' END
            """;
        jdbcTemplate.update(sql, params(instrumentToken, tradingDate, timeframe)
                .addValue("correctionEventId", correctionEventId));
    }

    @Override
    public Optional<Long> transitionToReprocessing(long instrumentToken, LocalDate tradingDate, String timeframe) {
        String sql = """
            UPDATE stale_candle_partitions SET status = 'REPROCESSING', claimed_generation = generation
            WHERE instrument_token = :instrumentToken AND trading_date = :tradingDate AND timeframe = :timeframe
                AND status = 'PENDING_REPROCESS'
            RETURNING generation
            """;
        return jdbcTemplate.query(sql, params(instrumentToken, tradingDate, timeframe),
                (rs, rowNum) -> rs.getLong("generation")).stream().findFirst();
    }

    @Override
    public boolean markReconciled(long instrumentToken, LocalDate tradingDate, String timeframe,
            long expectedGeneration, UUID reconciledByJobId) {
        String sql = """
            UPDATE stale_candle_partitions SET status = 'RECONCILED', reconciled_at = now(),
                reconciled_by_job_id = :reconciledByJobId
            WHERE instrument_token = :instrumentToken AND trading_date = :tradingDate AND timeframe = :timeframe
                AND status = 'REPROCESSING' AND generation = :expectedGeneration
            """;
        MapSqlParameterSource p = params(instrumentToken, tradingDate, timeframe)
                .addValue("reconciledByJobId", reconciledByJobId, Types.OTHER)
                .addValue("expectedGeneration", expectedGeneration);
        return jdbcTemplate.update(sql, p) > 0;
    }

    @Override
    public boolean abandonReprocessing(long instrumentToken, LocalDate tradingDate, String timeframe) {
        String sql = """
            UPDATE stale_candle_partitions SET status = 'PENDING_REPROCESS'
            WHERE instrument_token = :instrumentToken AND trading_date = :tradingDate AND timeframe = :timeframe
                AND status = 'REPROCESSING'
            """;
        return jdbcTemplate.update(sql, params(instrumentToken, tradingDate, timeframe)) > 0;
    }

    @Override
    public Optional<StaleCandlePartition> find(long instrumentToken, LocalDate tradingDate, String timeframe) {
        String sql = SELECT_COLUMNS
                + " WHERE instrument_token = :instrumentToken AND trading_date = :tradingDate AND timeframe = :timeframe";
        return jdbcTemplate.query(sql, params(instrumentToken, tradingDate, timeframe), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public List<StaleCandlePartition> findByStatus(StalePartitionStatus status) {
        String sql = SELECT_COLUMNS + " WHERE status = :status";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("status", status.name()), ROW_MAPPER);
    }

    private MapSqlParameterSource params(long instrumentToken, LocalDate tradingDate, String timeframe) {
        return new MapSqlParameterSource()
                .addValue("instrumentToken", instrumentToken)
                .addValue("tradingDate", Date.valueOf(tradingDate))
                .addValue("timeframe", timeframe);
    }

    private static final String SELECT_COLUMNS = """
        SELECT instrument_token, trading_date, timeframe, first_marked_at, last_marked_at, correction_count,
               status, generation, claimed_generation, last_correction_event_id, reconciled_at, reconciled_by_job_id
        FROM stale_candle_partitions
        """;

    private static final RowMapper<StaleCandlePartition> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        Timestamp reconciledAt = rs.getTimestamp("reconciled_at");
        long claimedGeneration = rs.getLong("claimed_generation");
        boolean claimedGenerationIsNull = rs.wasNull();
        return new StaleCandlePartition(
                rs.getLong("instrument_token"),
                rs.getDate("trading_date").toLocalDate(),
                rs.getString("timeframe"),
                rs.getTimestamp("first_marked_at").toInstant(),
                rs.getTimestamp("last_marked_at").toInstant(),
                rs.getInt("correction_count"),
                StalePartitionStatus.valueOf(rs.getString("status")),
                rs.getLong("generation"),
                claimedGenerationIsNull ? null : claimedGeneration,
                rs.getString("last_correction_event_id"),
                reconciledAt == null ? null : reconciledAt.toInstant(),
                (UUID) rs.getObject("reconciled_by_job_id")
        );
    };
}
