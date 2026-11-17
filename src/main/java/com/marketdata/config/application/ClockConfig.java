package com.marketdata.config.application;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;
import java.time.ZoneOffset;

@Configuration
public class ClockConfig {

    @Bean
    public Clock clock() {
        // Enforce strictly coordinated UTC timestamp generation across nodes
        return Clock.system(ZoneOffset.UTC);
    }
}