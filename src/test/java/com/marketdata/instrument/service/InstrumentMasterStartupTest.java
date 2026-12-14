package com.marketdata.instrument.service;

import com.marketdata.instrument.model.MasterVersionRecord;
import com.marketdata.instrument.parser.InstrumentParser;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.validator.InstrumentValidator;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.event.EventListener;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InstrumentMasterStartupTest {
    @Test
    void activeMasterNotificationReachesAnnotationListenerAfterStartup() {
        var versionId = UUID.randomUUID();
        var repo = mock(InstrumentRepository.class);
        var resolver = mock(InstrumentResolver.class);
        when(repo.getActiveMasterVersion()).thenReturn(Optional.of(
                MasterVersionRecord.createInitial(versionId, "fixture://warm-master")));
        when(repo.loadInstrumentsByVersion(versionId)).thenReturn(List.of());
        when(repo.loadDerivativesByVersion(versionId)).thenReturn(List.of());
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(RecordingListener.class);
            context.registerBean(InstrumentMasterServiceImpl.class, () -> new InstrumentMasterServiceImpl(
                    mock(InstrumentProvider.class), mock(InstrumentParser.class), mock(InstrumentValidator.class),
                    repo, resolver, context));
            context.refresh();
            verify(resolver).reloadCache(List.of(), List.of());
            assertThat(context.getBean(RecordingListener.class).events)
                    .containsExactly(new InstrumentMasterSyncedEvent(versionId, List.of(), List.of()));
        }
    }

    static class RecordingListener {
        final List<InstrumentMasterSyncedEvent> events = new ArrayList<>();

        @EventListener
        void onMaster(InstrumentMasterSyncedEvent event) {
            events.add(event);
        }
    }
}
