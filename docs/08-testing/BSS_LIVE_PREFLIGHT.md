# BSS-01L connectivity preflight, 18 December 2026

The later owner-approved live run is recorded in the [BSS-01L live connectivity report](BSS_LIVE_VERIFICATION.md).

**PARTIALLY VERIFIED — SPECIFIC GAPS REMAIN.** The owner directed the run to stop short of live authentication. The work verified an isolated startup, TLS, callback routing and S1's waiting-for-auth behavior. No live observation window started. [S1 PR #1](https://github.com/vishal-gite/market-data-service/pull/1)

The tested S1 revision was `c8bdbbdc230139776f937e9f690af272dd237f43` and the tested BSS revision was `262ff301cb42f79fbd3e12494f56ce6cd3cbd65c`. Both matched their published refs before rebuilding. The S1 package used `mvn -o -DskipTests package` and BSS used `mvn -o -B -DskipTests package`. The prior broker-free regression evidence applies to those sources. [Recovery review](BROKER_SESSION_RECOVERY.md)

| Check | Disposition | Observed result |
| --- | --- | --- |
| Published revisions and isolated infrastructure | **PASS** | Both artifacts built. Docker, Kafka, TimescaleDB, separate BSS PostgreSQL and Redis were healthy in a new namespace. The normalized topic had 16 partitions and a zero end-offset sum during pre-feed. Existing gateway and qualification resources stayed stopped. |
| BSS database and callback routing | **PASS** | BSS readiness returned HTTP 200. The exact loopback callback returned HTTP 503 with `ISSUER_FENCED` and `Cache-Control: no-store`. The synthetic BSS account had generation 0, zero login attempts and zero socket claims. |
| TLS and browser trust | **PASS** | Normal hostname and certificate validation negotiated TLS 1.3. Edge loaded BSS readiness while the exact loopback leaf was temporarily trusted under the current Windows user. The leaf was removed after the check. Its thumbprint is absent from both Windows trust stores checked. |
| S1 pre-feed startup and ownership | **PASS** | S1 liveness was UP. The BSS consumer reported `WAITING_FOR_AUTH` and the socket state was `SUSPENDED`. Feed readiness returned HTTP 503. The synthetic NIFTY-first manifest loaded, one isolated gateway claim was present, and runtime mappings and beans showed the BSS consumer without a local Kite issuer. |
| Intended live scope and mode | **PARTIAL** | The retained live manifest was verified separately. It covers NIFTY 50, India VIX, two NIFTY futures and 28 NIFTY options, with no BANKNIFTY entry. Live subscription acknowledgements, actual instrument coverage and FULL delivery were not observed. |
| Live authentication, socket budget and stability | **NOT TESTED** | No real session was initiated, consumed or rotated. No live socket opened. |
| Live data, clocks and committed identity reconciliation | **NOT TESTED** | Received, accepted, rejected, duplicate, persisted and unreconciled live observations were not measured. Exchange timestamps, provider fields, binary decoding, instrument ordering, deduplication, Kafka and SQL reconciliation were outside this pre-feed window. |
| Live candles, latency and throughput | **NOT TESTED** | No live candle window completed in this run. |
| Trading operations | **PASS** | Zero trading endpoint calls and zero orders. The isolated mock recorded one instrument-master request and zero sockets. |

## Certificate verification

JDK 21 `keytool` generated a self-signed server leaf locally. Its public export, PKCS#12 re-export and served certificate matched. It has `CA=false`, Server Authentication usage and only `localhost` and `127.0.0.1` SANs. Validity was 18 December 2026 11:16:31 IST to 19 December 2026 11:16:31 IST. The Windows thumbprint is `6F58E3D2FB37DEB6C4D75171D87B5EB1C9075DED` and SHA-256 is `fd4cc4dc06fbc9d20fb86b953688e51716bbc69a04c50c8d2a7d65287b85c2b4`.

Temporary browser trust used only the public leaf in `CurrentUser\Root`. The private key and password stayed in restricted local files. No system-wide trust change was made. The exact removal was:

```powershell
Remove-Item -LiteralPath 'Cert:\CurrentUser\Root\6F58E3D2FB37DEB6C4D75171D87B5EB1C9075DED'
```

The fresh verification containers were stopped and their volumes retained. Live testing still requires the owner's authorization to begin manual authentication, a verified Kite account binding and a valid certificate for the registered callback. Use a fresh live database binding and the actual pinned manifest. The isolated synthetic binding is reserved for broker-free preflight. The original S1 and QFAE release gates remain open. [BSS manual-login runbook](https://github.com/vishal-gite/broker-session-service/blob/262ff301cb42f79fbd3e12494f56ce6cd3cbd65c/docs/OPERATIONS.md#manual-login) · [Release boundary](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary)
