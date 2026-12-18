package com.marketdata;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.security.servlet.UserDetailsServiceAutoConfiguration;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(exclude = UserDetailsServiceAutoConfiguration.class)
@EnableScheduling
@EnableAsync
@ConfigurationPropertiesScan
public class MarketDataServiceApplication {

	private static final Logger log = LoggerFactory.getLogger(MarketDataServiceApplication.class);

	public static void main(String[] args) {
		long startTime = System.currentTimeMillis();

		var context = SpringApplication.run(MarketDataServiceApplication.class, args);

		long startupDuration = System.currentTimeMillis() - startTime;
		log.info("====================================================================");
		log.info("🚀 MARKET DATA PLATFORM (market-data-service) SUCCESSFULLY STARTED");
		log.info("Runtime Environment: Java 21 Virtual Threads & Spring Boot 3.3 Active");
		log.info("Startup Duration: {} ms", startupDuration);
		log.info("Active Application Profiles: {}", java.util.Arrays.toString(context.getEnvironment().getActiveProfiles()));
		log.info("====================================================================");
	}
}
