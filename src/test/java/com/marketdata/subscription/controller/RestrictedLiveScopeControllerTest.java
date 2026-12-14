package com.marketdata.subscription.controller;

import com.marketdata.config.security.ServiceApiTokenFilter;
import com.marketdata.config.security.WebSecurityConfig;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = RestrictedLiveScopeController.class,
        properties = "marketdata.security.service-api-token=fixture-scope-token")
@Import({WebSecurityConfig.class, ServiceApiTokenFilter.class})
class RestrictedLiveScopeControllerTest {
    @Autowired MockMvc mvc;
    @MockBean LiveGatewayOwnership ownership;
    @MockBean RestrictedLiveUniverse universe;

    @Test
    void requiresServiceAuthenticationAndReportsTheGatewayPin() throws Exception {
        when(ownership.acceptsLiveWork()).thenReturn(true);
        when(universe.enabled()).thenReturn(true);
        when(universe.deploymentPolicy()).thenReturn(
                com.marketdata.subscription.selection.SelectionProperties.DeploymentPolicy.SINGLE_UNDERLYING);
        when(universe.manifestSha256()).thenReturn("a".repeat(64));

        mvc.perform(get("/api/v1/subscriptions/live-scope")).andExpect(status().is4xxClientError());
        mvc.perform(get("/api/v1/subscriptions/live-scope").header("Authorization", "Bearer fixture-scope-token"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.gateway").value(true))
                .andExpect(jsonPath("$.restricted").value(true))
                .andExpect(jsonPath("$.deploymentPolicy").value("SINGLE_UNDERLYING"))
                .andExpect(jsonPath("$.manifestSha256").value("a".repeat(64)));
    }
}
