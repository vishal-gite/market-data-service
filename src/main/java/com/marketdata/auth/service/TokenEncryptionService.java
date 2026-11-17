package com.marketdata.auth.service;

public interface TokenEncryptionService {
    String encrypt(String plainText);
    String decrypt(String cipherText);
}