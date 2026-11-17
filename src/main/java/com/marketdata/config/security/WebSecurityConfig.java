package com.marketdata.config.security;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
@EnableWebSecurity
public class WebSecurityConfig {

    private final ServiceApiTokenFilter serviceApiTokenFilter;

    public WebSecurityConfig(ServiceApiTokenFilter serviceApiTokenFilter) {
        this.serviceApiTokenFilter = serviceApiTokenFilter;
    }

    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http
                .csrf(AbstractHttpConfigurer::disable)
                .cors(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        // Actuator Health & Metrics endpoints for Prometheus
                        .requestMatchers("/actuator/**").permitAll()
                        // Kite Auth Callback Endpoint
                        .requestMatchers("/api/v1/auth/kite/**").permitAll()
                        // Swagger / API documentation
                        .requestMatchers("/v3/api-docs/**", "/swagger-ui/**").permitAll()
                        // All other internal REST API management calls
                        .anyRequest().authenticated()
                )
                .addFilterBefore(serviceApiTokenFilter, UsernamePasswordAuthenticationFilter.class);

        return http.build();
    }
}