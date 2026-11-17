package com.marketdata.auth.repository;

import com.marketdata.auth.model.AuthSession;
import com.marketdata.auth.model.AuthStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcAccessTokenRepository implements AccessTokenRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcAccessTokenRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<AuthSession> SESSION_ROW_MAPPER = new RowMapper<>() {
        @Override
        public AuthSession mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new AuthSession(
                    rs.getObject("id", UUID.class),
                    rs.getString("provider"),
                    rs.getString("api_key"),
                    rs.getString("encrypted_access_token"),
                    rs.getString("encrypted_public_token"),
                    rs.getString("user_id"),
                    rs.getString("user_name"),
                    rs.getTimestamp("created_at").toInstant(),
                    rs.getTimestamp("expires_at").toInstant(),
                    AuthStatus.valueOf(rs.getString("status")),
                    rs.getBoolean("is_active")
            );
        }
    };

    @Override
    @Transactional
    public void save(AuthSession session) {
        String sql = """
            INSERT INTO auth_session_tokens (
                id, provider, api_key, encrypted_access_token, encrypted_public_token,
                user_id, user_name, created_at, expires_at, status, is_active
            ) VALUES (
                :id, :provider, :apiKey, :encryptedAccessToken, :encryptedPublicToken,
                :userId, :userName, :createdAt, :expiresAt, :status, :isActive
            )
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", session.id())
                .addValue("provider", session.provider())
                .addValue("apiKey", session.apiKey())
                .addValue("encryptedAccessToken", session.encryptedAccessToken())
                .addValue("encryptedPublicToken", session.encryptedPublicToken())
                .addValue("userId", session.userId())
                .addValue("userName", session.userName())
                .addValue("createdAt", Timestamp.from(session.createdAt()))
                .addValue("expiresAt", Timestamp.from(session.expiresAt()))
                .addValue("status", session.status().name())
                .addValue("isActive", session.isActive());

        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<AuthSession> findActiveSession(String provider) {
        String sql = """
            SELECT id, provider, api_key, encrypted_access_token, encrypted_public_token,
                   user_id, user_name, created_at, expires_at, status, is_active
            FROM auth_session_tokens
            WHERE provider = :provider AND is_active = TRUE
            ORDER BY created_at DESC
            LIMIT 1
        """;

        MapSqlParameterSource params = new MapSqlParameterSource("provider", provider);
        List<AuthSession> results = jdbcTemplate.query(sql, params, SESSION_ROW_MAPPER);
        return results.isEmpty() ? Optional.empty() : Optional.of(results.getFirst());
    }

    @Override
    @Transactional
    public void deactivateAll(String provider) {
        String sql = """
            UPDATE auth_session_tokens
            SET is_active = FALSE, status = 'REVOKED'
            WHERE provider = :provider AND is_active = TRUE
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource("provider", provider));
    }

    @Override
    @Transactional
    public void updateStatus(UUID id, AuthStatus status) {
        String sql = """
            UPDATE auth_session_tokens
            SET status = :status, is_active = (CASE WHEN :status = 'ACTIVE' THEN TRUE ELSE FALSE END)
            WHERE id = :id
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("status", status.name());
        jdbcTemplate.update(sql, params);
    }
}