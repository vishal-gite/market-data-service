# Kite session ownership extraction

[BSS](https://github.com/vishal-gite/broker-session-service) owns the Kite application secret, owner login, callback, request-token exchange, account and application verification, encrypted session persistence, profile validation, expiry, rotation and explicit revocation. The owner uses the [BSS operations runbook](https://github.com/vishal-gite/broker-session-service/blob/main/docs/OPERATIONS.md) for login and deployment.

## Deleted from S1

| Source | Responsibility moved to BSS |
| --- | --- |
| `auth/service/KiteAuthService.java` and `KiteAuthServiceImpl.java` | Issuance, token caching and centrally managed session lifecycle |
| `auth/provider/KiteAuthProvider.java` and `KiteConnectAuthProvider.java` | Login URL, broker exchange and profile calls |
| `auth/controller/KiteAuthController.java`, `KiteAuthExceptionHandler.java` and their DTOs and exceptions | Owner, callback and legacy status routes |
| `auth/validator/AuthCallbackValidator.java` | Callback validation and correlation |
| `auth/repository/AccessTokenRepository.java` and `JdbcAccessTokenRepository.java` | Provider-wide token storage and deactivation |
| `auth/model/AuthSession.java`, `AuthStatus.java` and `auth/service/AuthSessionDetails.java` | Local owner lifecycle records |
| `auth/scheduler/AuthSessionScheduler.java` and `auth/event/KiteSessionAuthenticatedEvent.java` | Local profile schedule and post-exchange application event |
| `auth/service/TokenEncryptionService.java`, `AesTokenEncryptionService.java` and `config/security/AesEncryptionConfig.java` | Kite-only token encryption and key wiring |

The old login, login URL, callback, status and revoke mappings under `/api/v1/auth/kite` are retired. Remove or disable their old routing during migration and register the BSS callback. Decommission use of the old S1 API-secret and encryption-key environment settings after rollback retention requirements are met. V4 and the retained `auth_session_tokens` table and rows stay in the database. BSS has new, independent migrations.

The [BSS-01R recovery review](../08-testing/BROKER_SESSION_RECOVERY.md) covers socket replacement, generation reconciliation and replay of current manifest subscriptions.

## Retained consumer and provider code

- `BrokerSessionClient`, `HttpBrokerSessionClient` and `BrokerSessionProperties` consume scoped generations from BSS. `BrokerSessionStatusController` exposes metadata with the existing service REST bearer.
- `WebSocketConnectionManagerImpl`, `JavaNetKiteWebSocketClient` and `KiteLiveMarketDataProvider` manage S1 feed startup, connection and subscription recovery. Every opening uses the S1 gateway fence, the configured universe and a durable BSS process allocation. The transport stops using rejected or expired generations.
- `KiteHistoricalClientImpl` and its HTTP transport use the same remote consumer binding while preserving the independent historical role, exchange-local time serialization and candle mapping. S1 retains SDK candle models and typed broker exceptions.
- Dhan static credential behavior, Angel One's inactive provider integration and its TOTP helper remain. No Kite store wiring was shared with them.
- Provider mappings, Kafka topics and wire payloads, TimescaleDB and Iceberg data, downstream QFAE/GMIE contracts and the NIFTY/BANKNIFTY manifest boundary stay on their existing execution paths.

## Reproduced legacy findings

A focused baseline test used the reviewed S1 code and mocked broker calls. The legacy status endpoint invoked the profile API despite its comment and marked the session invalid on a simulated temporary failure. Lookup and deactivation used a provider-only key. Revoke was callable without authentication and changed local records without invalidating the remote token.

BSS supplies metadata-only status, distinguishes a typed broker rejection from temporary validation failure, and pins the owner/account/application identity. BSS records ambiguous exchanges and logouts. Owner-only operations distinguish local withdrawal from confirmed broker invalidation.

The extraction's broker-free ledger records packaged runtime checks and the migration, rollback and static deletion audits. The later BSS-01L smoke exercised an owner-completed Kite callback and the live S1 path. The original NIFTY qualification still follows the S1 release gates. [BSS verification ledger](https://github.com/vishal-gite/broker-session-service/blob/main/docs/VERIFICATION.md) · [Live connectivity report](../08-testing/BSS_LIVE_VERIFICATION.md) · [Current S1 live gates](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary)
