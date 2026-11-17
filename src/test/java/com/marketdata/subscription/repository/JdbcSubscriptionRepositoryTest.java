package com.marketdata.subscription.repository;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class JdbcSubscriptionRepositoryTest {

    @Test
    void persistsPendingAddWithNullCurrentModeAndRequestedDesiredMode() {
        NamedParameterJdbcTemplate jdbcTemplate = mock(NamedParameterJdbcTemplate.class);
        JdbcSubscriptionRepository repository = new JdbcSubscriptionRepository(jdbcTemplate);
        SubscriptionTarget target = new SubscriptionTarget(
                123L, "TEST", "NSE", SubscriptionMode.QUOTE,
                SubscriptionPriority.CRITICAL_SPOT, "test"
        );
        SubscriptionRecord pending = SubscriptionRecord.createInitial(target, "WS_CONN_0");

        repository.upsertBatch(List.of(pending));

        ArgumentCaptor<MapSqlParameterSource[]> parameters =
                ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbcTemplate).batchUpdate(anyString(), parameters.capture());
        assertNull(parameters.getValue()[0].getValue("currentMode"));
        assertEquals("QUOTE", parameters.getValue()[0].getValue("desiredMode"));
    }
}
