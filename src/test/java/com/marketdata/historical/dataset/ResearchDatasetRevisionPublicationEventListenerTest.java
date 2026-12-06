package com.marketdata.historical.dataset;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class ResearchDatasetRevisionPublicationEventListenerTest {

    private final ResearchDatasetRevisionPublicationService publicationService = mock(ResearchDatasetRevisionPublicationService.class);
    private final ResearchDatasetRevisionPublicationEventListener listener =
            new ResearchDatasetRevisionPublicationEventListener(publicationService);

    @Test
    void delegatesToThePublicationService() {
        UUID revisionId = UUID.randomUUID();
        ResearchDatasetRevisionPublicationRequested event = new ResearchDatasetRevisionPublicationRequested(
                revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        listener.onPublicationRequested(event);

        verify(publicationService).publishReliably(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
    }

    @Test
    void neverPropagatesAnUnexpectedExceptionFromThePublicationService() {
        UUID revisionId = UUID.randomUUID();
        ResearchDatasetRevisionPublicationRequested event = new ResearchDatasetRevisionPublicationRequested(
                revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        doThrow(new RuntimeException("unexpected"))
                .when(publicationService).publishReliably(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        listener.onPublicationRequested(event);
    }
}
