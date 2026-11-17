package com.marketdata;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest
@EmbeddedKafka(partitions = 1, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@EnabledIfSystemProperty(named = "isolated.test.infrastructure", matches = "true")
class MarketDataServiceApplicationTests {

	@DynamicPropertySource
	static void configureIsolatedDependencies(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", () -> requiredTestProperty("isolated.test.postgres.url"));
		registry.add("spring.datasource.username", () -> requiredTestProperty("isolated.test.postgres.username"));
		registry.add("spring.datasource.password", () -> requiredTestProperty("isolated.test.postgres.password"));
		registry.add("spring.data.redis.host", () -> requiredTestProperty("isolated.test.redis.host"));
		registry.add("spring.data.redis.port", () -> Integer.parseInt(
				requiredTestProperty("isolated.test.redis.port")));
		registry.add("spring.data.redis.password", () -> "");
	}

	private static String requiredTestProperty(String name) {
		String value = System.getProperty(name);
		if (value == null || value.isBlank()) {
			throw new IllegalStateException("Missing isolated integration-test property: " + name);
		}
		return value;
	}

	@Test
	void contextLoads() {
	}

}
