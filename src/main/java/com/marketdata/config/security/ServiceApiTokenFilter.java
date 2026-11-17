package com.marketdata.config.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Component
public class ServiceApiTokenFilter extends OncePerRequestFilter {

    private static final String BEARER_PREFIX = "Bearer ";

    private final byte[] configuredToken;

    public ServiceApiTokenFilter(
            @Value("${marketdata.security.service-api-token:}") String serviceApiToken
    ) {
        this.configuredToken = serviceApiToken == null
                ? new byte[0]
                : serviceApiToken.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String authorization = request.getHeader("Authorization");
        if (authorization != null && authorization.startsWith(BEARER_PREFIX)
                && configuredToken.length > 0) {
            byte[] suppliedToken = authorization.substring(BEARER_PREFIX.length())
                    .getBytes(StandardCharsets.UTF_8);
            if (!MessageDigest.isEqual(configuredToken, suppliedToken)) {
                response.sendError(HttpServletResponse.SC_UNAUTHORIZED, "Invalid service API token");
                return;
            }
            SecurityContextHolder.getContext().setAuthentication(
                    new UsernamePasswordAuthenticationToken(
                            "service-client",
                            null,
                            AuthorityUtils.createAuthorityList("ROLE_SERVICE_API")
                    )
            );
        }
        filterChain.doFilter(request, response);
    }
}
