package com.marketdata.historical.archive;

import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Part 1 residual remediation (item 9): a real {@link AnnotationConfigApplicationContext}
 * startup test proving Spring actually selects {@link HistoricalArchiveEventPublisher}'s
 * fullest (7-arg, {@code @Autowired}-marked) constructor when every collaborator bean --
 * including {@link HistoricalArchivePublicationTracker} -- is present, rather than merely
 * asserting this by code inspection.
 */
class HistoricalArchiveEventPublisherWiringTest {

    @Test
    void springSelectsTheFullestConstructorWhenAllCollaboratorBeansArePresent() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.registerBean("durableKafkaTemplate", KafkaTemplate.class, () -> mock(KafkaTemplate.class));
            ctx.registerBean(KafkaTopicProperties.class, () -> new KafkaTopicProperties(
                    "marketdata.ticks.normalized", "marketdata.candles.1m", "marketdata.quality.dlq",
                    "marketdata.system.events"));
            ctx.registerBean(CanonicalInstrumentMappingService.class, () -> mock(CanonicalInstrumentMappingService.class));
            ctx.registerBean(CanonicalInstrumentRepository.class, () -> mock(CanonicalInstrumentRepository.class));
            ctx.registerBean(HistoricalArchiveSpooler.class, () -> mock(HistoricalArchiveSpooler.class));
            ctx.registerBean(LiveMarketDataProvider.class, LiveMarketDataProvider::new);
            ctx.registerBean(HistoricalBackfillRepository.class, () -> mock(HistoricalBackfillRepository.class));
            ctx.registerBean(HistoricalArchivePublicationTracker.class);
            ctx.registerBean(HistoricalArchiveEventPublisher.class);

            ctx.refresh();

            HistoricalArchiveEventPublisher publisher = ctx.getBean(HistoricalArchiveEventPublisher.class);
            assertThat(publisher).isNotNull();
            // Only the 7-arg constructor assigns a non-null publicationTracker field; if Spring
            // had instead picked a shorter overload, this would be null via the delegating
            // this(...) call chain.
            assertThat(extractPublicationTracker(publisher)).isInstanceOf(HistoricalArchivePublicationTracker.class);
        }
    }

    private Object extractPublicationTracker(HistoricalArchiveEventPublisher publisher) {
        try {
            var field = HistoricalArchiveEventPublisher.class.getDeclaredField("publicationTracker");
            field.setAccessible(true);
            return field.get(publisher);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Failed to read publicationTracker field via reflection", e);
        }
    }
}
