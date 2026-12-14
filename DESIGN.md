
# System Architecture – Savanna Fresh Foods

```mermaid
flowchart TD
    A["Python IoT Simulator"] -->|"JSON sensor events"| B["Redpanda Broker"]
    B --> C["cold_chain Topic"]
    C --> D["Python Consumer"]

    D --> E["Event-Time Processing"]
    E --> F["5-Minute Tumbling Windows"]
    E --> G["60-Second Watermark"]

    G --> H{"Window closed?"}
    H -->|"No"| F
    H -->|"Yes"| I["Window Aggregation"]

    I --> J[("SQLite: windows")]

    D --> K["Late Event Handler"]
    K --> L["cold_chain_late Topic"]
    K --> M[("SQLite: late_events")]

    D --> N["Temperature Alert Module"]
    N --> O["Sustained >8°C for 5 Minutes"]
    O --> P[("Alert Records / Notification Output")]

    J --> Q["Streamlit Dashboard"]
    M --> Q
    Q --> R["Live Monitoring and Visualization"]
```

## Main Components

1. **Simulator:** Generates JSON temperature events for cold-room devices.
2. **Redpanda:** Streams sensor events through Kafka-compatible topics.
3. **Consumer:** Processes incoming events.
4. **Window processor:** Calculates five-minute temperature aggregates.
5. **Watermark:** Handles event-time lateness.
6. **SQLite:** Stores aggregates, late events and alert information.
7. **Alert module:** Detects sustained high-temperature conditions.
8. **Streamlit:** Displays the processed monitoring information.
