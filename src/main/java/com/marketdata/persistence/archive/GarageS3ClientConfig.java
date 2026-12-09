package com.marketdata.persistence.archive;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.net.URI;

/**
 * Batch 7: builds the {@link S3Client} bean used to promote locally-staged tick/depth cold
 * storage archives to the existing Garage (S3-compatible) object store (the same instance
 * flink-datalake already writes Iceberg/Parquet data to -- see {@code docker-compose.yml}).
 *
 * <p>Only activated when {@code marketdata.archive.remote.enabled=true}; otherwise no
 * {@link S3Client} bean is created and {@link GarageRemoteArchivePromoter} is not registered
 * either, so a developer running without Garage configured pays no cost and needs no
 * credentials (mandate section 9: practical for a resource-constrained individual developer).</p>
 */
@Configuration
@ConditionalOnProperty(name = "marketdata.archive.remote.enabled", havingValue = "true")
public class GarageS3ClientConfig {

    @Bean
    public S3Client remoteArchiveS3Client(
            @Value("${marketdata.archive.remote.endpoint}") String endpoint,
            @Value("${marketdata.archive.remote.access-key}") String accessKey,
            @Value("${marketdata.archive.remote.secret-key}") String secretKey
    ) {
        return S3Client.builder()
                .endpointOverride(URI.create(endpoint))
                .region(Region.of("garage-local"))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(accessKey, secretKey)))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build();
    }
}
