# System context

MBDC is generic market-data infrastructure. The first deployment selects NIFTY 50, configured derivatives and India VIX. The diagram shows the target qualification topology built with existing MBDC and QFAE components. Provider sessions and the release envelope remain to be qualified.

```mermaid
flowchart LR
    Kite["Kite live market data"] --> Gate["One restricted Java MBDC gateway"]
    Gate --> Bus["Kafka canonical market events"]
    Gate --> Data["TimescaleDB and Redis"]
    Gate --> Pin["Authenticated shared manifest pin"]
    Bus --> Legacy["QFAE legacy external authority"]
    Bus --> Shadow["QFAE private Kafka Streams shadow"]
    Pin --> Shadow
    Shadow --> SQL["Independent SQL projector"]
    Providers["Configured historical providers"] --> History["Independent MBDC historical role"]
    History --> Archive["Archive Kafka and Flink jobs"]
    Archive --> Store["Iceberg and Garage"]
    SQL -. "Future qualified contract" .-> Features["Service 3 Feature Engineering"]
```

MBDC owns market-data contracts, storage and lineage. QFAE owns deterministic analytics and operates on declared source and reference evidence. Service 3 owns transformed features, training inputs and labels. Prediction and trading are outside these service boundaries. [Scope](../01-overview/SCOPE_AND_BOUNDARIES.md) · [Execution flows](KEY_FLOWS.md)

The same Java gateway can use the broader configuration once BANKNIFTY is qualified. The restricted profile disallows the independent alternative live feeds. Dhan and Angel One status and historical coverage are recorded separately. Additional QFAE workers require compatible epochs and workloads, and full multi-host qualification is still open. Historical Flink processing remains on separate jobs from the selected Java/Kafka Streams live analytics. [Providers](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md) · [Deployment](../09-operations/RUNBOOKS.md)
