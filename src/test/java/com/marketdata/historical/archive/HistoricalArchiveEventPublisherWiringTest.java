package com.marketdata.historical.archive;

import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Batch 2 (R1.10/R1.11/R1.12) rewrite of the former Part 1 wiring test: proves a real
 * {@link AnnotationConfigApplicationContext} can actually construct
 * {@link HistoricalArchiveEventPublisher} and {@link HistoricalArchiveOutboxDispatcher} with
 * every collaborator bean present, now that the publisher is wired directly against the
 * {@code historical_archive_outbox} transactional-outbox repository and dispatcher rather than
 * the old disk-spooler/{@code HistoricalArchivePublicationTracker} pair (which this class no
 * longer depends on at all).
 */
class HistoricalArchiveEventPublisherWiringTest {

    @Test
    void springConstructsThePublisherAndDispatcherWhenAllCollaboratorBeansArePresent() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.registerBean("durableKafkaTemplate", KafkaTemplate.class, () -> mock(KafkaTemplate.class));
            ctx.registerBean(KafkaTopicProperties.class, () -> new KafkaTopicProperties(
                    "marketdata.ticks.normalized", "marketdata.candles.1m", "marketdata.quality.dlq",
                    "marketdata.system.events"));
            ctx.registerBean(CanonicalInstrumentMappingService.class, () -> mock(CanonicalInstrumentMappingService.class));
            ctx.registerBean(CanonicalInstrumentRepository.class, () -> mock(CanonicalInstrumentRepository.class));
            ctx.registerBean(LiveMarketDataProvider.class, LiveMarketDataProvider::new);
            ctx.registerBean(HistoricalArchiveOutboxRepository.class, () -> mock(HistoricalArchiveOutboxRepository.class));
            ctx.registerBean(HistoricalArchiveOutboxDispatcher.class, () -> new HistoricalArchiveOutboxDispatcher(
                    ctx.getBean(HistoricalArchiveOutboxRepository.class),
                    mock(KafkaTemplate.class),
                    ctx.getBean(KafkaTopicProperties.class),
                    10, 200, 10
            ));
            ctx.registerBean(HistoricalArchiveEventPublisher.class);

            ctx.refresh();

            HistoricalArchiveEventPublisher publisher = ctx.getBean(HistoricalArchiveEventPublisher.class);
            HistoricalArchiveOutboxDispatcher dispatcher = ctx.getBean(HistoricalArchiveOutboxDispatcher.class);
            assertThat(publisher).isNotNull();
            assertThat(dispatcher).isNotNull();
            // The publisher must never depend on the publication tracker (which itself depends
            // on HistoricalBackfillRepository) -- confirmed here by never registering that bean
            // at all: a successful refresh() with HistoricalArchiveEventPublisher present proves
            // no such dependency exists.
            assertThat(ctx.getBeanNamesForType(HistoricalArchivePublicationTracker.class)).isEmpty();
        }
    }
}
