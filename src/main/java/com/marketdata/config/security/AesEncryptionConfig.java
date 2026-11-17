package com.marketdata.config.security;

import com.marketdata.config.application.ApplicationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

@Configuration
public class AesEncryptionConfig {

    @Bean
    public SecretKey aesSecretKey(ApplicationProperties properties) throws NoSuchAlgorithmException {
        String keyString = properties.provider().kite().encryptionKey();

        // Ensure standard 256-bit cryptographic key using SHA-256 digest
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        byte[] keyBytes = sha.digest(keyString.getBytes(StandardCharsets.UTF_8));

        return new SecretKeySpec(keyBytes, "AES");
    }
}