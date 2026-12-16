package com.marketdata.persistence.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@EnabledIfSystemProperty(named = "mbdc.recovery.kafka-test", matches = "true")
class CommittedTickPersistenceTest {
    private static final String TOPIC = "marketdata.ticks.normalized";
    private static final String KEY = UUID.randomUUID().toString();

    @Test
    void reconcilesCommittedIdentitiesInSqlAndResumesWithoutDuplicates() throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
        broker.brokerProperties(Map.of("transaction.state.log.min.isr", "1",
                "transaction.state.log.replication.factor", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        String bootstrap = broker.getBrokersAsString();
        var properties = new KafkaProperties();
        properties.setBootstrapServers(List.of(bootstrap));
        var json = new ObjectMapper().findAndRegisterModules();
        var mapper = new DefaultPersistenceEntityMapper();
        var owner = mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var provider = new LiveMarketDataProvider();
        var configuration = new CommittedTickPersistence();
        var expected = new HashSet<UUID>();
        try (var postgres = EmbeddedPostgres.builder().start();
             var admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
             var writer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", bootstrap,
                     "transactional.id", "isolated-accepted-source"), new StringSerializer(), new StringSerializer())) {
            var source = postgres.getPostgresDatabase();
            var jdbc = new JdbcTemplate(source);
            jdbc.execute("""
                    CREATE TABLE market_ticks (
                      tick_id uuid, time timestamptz, system_ingress_time timestamptz, instrument_token bigint,
                      last_price numeric, last_traded_quantity int, volume_traded bigint, average_traded_price numeric,
                      open_interest bigint, open_interest_day_high bigint, open_interest_day_low bigint,
                      total_buy_quantity int, total_sell_quantity int, exchange_timestamp timestamptz, market_depth jsonb,
                      canonical_instrument_id uuid, last_traded_timestamp timestamptz, PRIMARY KEY(time,instrument_token,tick_id))
                    """);
            var repository = new JdbcTimescaleTickRepository(jdbc, new NamedParameterJdbcTemplate(source), json);
            var manager = new DataSourceTransactionManager(source);
            var topics = new KafkaTopicProperties(TOPIC, "candle", "quality", "system");
            var id = admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10, TimeUnit.SECONDS).get(TOPIC).topicId();
            writer.initTransactions();
            writer.beginTransaction();
            var tick = tick(0);
            for (int i = 0; i < 32; i++) {
                var next = tick(i);
                expected.add(mapper.toTickEntity(next).tickId());
                writer.send(wire(json, next, true)).get(5, TimeUnit.SECONDS);
            }
            writer.send(wire(json, tick, true)).get(5, TimeUnit.SECONDS);
            writer.send(wire(json, tick(90), false)).get(5, TimeUnit.SECONDS);
            writer.commitTransaction();
            writer.beginTransaction();
            writer.send(wire(json, tick(91), true)).get(5, TimeUnit.SECONDS);
            writer.abortTransaction();
            assertThat(sqlIds(jdbc)).isEmpty();

            var first = configuration.committedTickPersistenceListener(properties, topics, admin, owner, provider,
                    json, mapper, repository, manager, id.toString());
            first.start();
            try {
                await(() -> sqlIds(jdbc).equals(expected));
                assertThat(jdbc.queryForObject("SELECT count(*) FROM market_ticks", Integer.class)).isEqualTo(32);
                await(() -> groupOffset(admin, first.getGroupId()) >= 34);
            } finally {
                first.stop();
            }

            var replacement = configuration.committedTickPersistenceListener(properties, topics, admin, owner, provider,
                    json, mapper, repository, manager, id.toString());
            writer.beginTransaction();
            writer.send(wire(json, tick, true)).get(5, TimeUnit.SECONDS);
            var later = tick(92);
            expected.add(mapper.toTickEntity(later).tickId());
            long finalOffset = writer.send(wire(json, later, true)).get(5, TimeUnit.SECONDS).offset();
            writer.commitTransaction();
            replacement.start();
            try {
                await(() -> groupOffset(admin, replacement.getGroupId()) > finalOffset);
                assertThat(sqlIds(jdbc)).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM market_ticks", Integer.class)).isEqualTo(33);
            } finally {
                replacement.stop();
            }
        } finally {
            broker.destroy();
        }
    }

    private static Set<UUID> sqlIds(JdbcTemplate jdbc) {
        return Set.copyOf(jdbc.query("SELECT tick_id FROM market_ticks", (rows, index) -> rows.getObject(1, UUID.class)));
    }

    private static long groupOffset(Admin admin, String group) throws Exception {
        var positions = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        var position = positions.get(new TopicPartition(TOPIC, 0));
        return position == null ? -1 : position.offset();
    }

    private static void await(CheckedCondition condition) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.reached()) {
            if (System.nanoTime() > end) throw new AssertionError("Committed tick reconciliation did not reach its fence");
            Thread.sleep(100);
        }
    }

    private static NormalizedTick tick(int sequence) {
        Instant exchange = Instant.parse("2026-12-15T05:00:00Z");
        return new NormalizedTick(101L, exchange.plusNanos(1_000L * (sequence + 1)), new BigDecimal("123.45"),
                50, (long) sequence, null, null, null, null, exchange, TimestampSource.EXCHANGE_WIRE, null);
    }

    private static ProducerRecord<String, String> wire(ObjectMapper json, NormalizedTick tick, boolean accepted) throws Exception {
        String instance = accepted ? "fixture" + EventMetadata.livePersistenceSuffix(ProviderName.KITE) : "historical-replay";
        var metadata = EventMetadata.create(EventType.TICK_NORMALIZED, tick.instrumentToken(), "1234567890", instance, KEY);
        return new ProducerRecord<>(TOPIC, KEY, json.writeValueAsString(new MarketEventEnvelope<>(metadata, tick)));
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean reached() throws Exception;
    }
}
