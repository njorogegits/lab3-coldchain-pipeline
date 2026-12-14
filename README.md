# Savanna Fresh Foods – Real-Time IoT Cold-Chain Monitoring Pipeline

## 1. Project Overview

This project implements a real-time IoT data pipeline for monitoring cold-chain storage temperatures at Savanna Fresh Foods.

The system simulates temperature readings from cold-room devices, streams events through Redpanda, processes incoming data using Python, stores aggregated results in SQLite, and displays monitoring information through a Streamlit dashboard.

The solution also includes event-time window processing, watermark-based late-event handling, and temperature threshold alert functionality.

## 2. System Architecture

The system follows this processing sequence:

1. Python simulator generates temperature events.
2. Redpanda receives events through the `cold_chain` topic.
3. Python consumer reads and processes incoming events.
4. Events are grouped into five-minute tumbling windows.
5. A 60-second allowed-lateness watermark determines when windows can close.
6. Late events are recorded in SQLite and forwarded to a separate Kafka-compatible topic.
7. Aggregated results are stored in SQLite.
8. Streamlit displays the processed information.
9. The alert module checks for sustained temperatures above 8°C.

## 3. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Event simulation and processing |
| Redpanda | Kafka-compatible event streaming |
| Docker Compose | Broker deployment |
| SQLite | Aggregated data and late-event storage |
| Streamlit | Live monitoring dashboard |
| Kafka Python client | Producer and consumer communication |

## 4. Project Structure

```text
lab3-coldchain-pipeline/
│
├── consumer.py
├── simulator.py
├── producer_test.py
├── alerts.py
├── dashboard.py
├── docker-compose.yml
├── coldchain.db
├── README.md
├── DESIGN.md
└── requirements.txt
```

Additional evidence and documentation can be stored in an `evidence/` folder.

## 5. System Configuration

The pipeline uses the following main settings:

- Window duration: 300 seconds (5 minutes)
- Allowed lateness: 60 seconds
- Temperature threshold: 8°C
- Minimum readings per window: 6
- Broker address: localhost:9092
- Main event topic: cold_chain
- Late-event topic: cold_chain_late
- Consumer group: coldchain-processor

## 6. Installation and Execution

### Prerequisites

Install or make available:

- Python 3
- Docker and Docker Compose
- Git
- Required Python packages

### Step 1: Clone the repository

```bash
git clone https://github.com/njorogegits/lab3-coldchain-pipeline.git
cd lab3-coldchain-pipeline
```

### Step 2: Install dependencies

```bash
pip install -r requirements.txt
```

### Step 3: Start Redpanda

```bash
docker compose up -d
```

Check the container:

```bash
docker compose ps
```

### Step 4: Start the consumer

Open a terminal and execute:

```bash
python consumer.py
```

### Step 5: Start the simulator

Open another terminal and execute:

```bash
python simulator.py
```

### Step 6: Start the dashboard

Open another terminal and execute:

```bash
streamlit run dashboard.py
```

Open the local dashboard address displayed in the terminal.

## 7. Event Processing

The consumer processes incoming sensor events using event-time tumbling windows.

For each device, the system calculates:

- Average temperature
- Minimum temperature
- Maximum temperature
- Number of readings
- Window start and end times
- Processing timestamp
- Window status

The system identifies insufficient data, normal temperature conditions and temperature breaches.

## 8. Late-Event Handling

A watermark is calculated using the maximum event timestamp observed minus the allowed lateness period.

Events arriving after their respective windows have closed are treated as late events.

Late events are:
- Forwarded to the `cold_chain_late` topic.
- Recorded in the SQLite `late_events` table.

## 9. Temperature Alerting

The alert module checks whether a device remains above the configured threshold of 8°C for five minutes.

The alert implementation is contained in `alerts.py`.

The alert test should be demonstrated using actual sensor events and captured as submission evidence. Specify the actual notification channel demonstrated in the project.

## 10. Database

The SQLite database is named:

`coldchain.db`

Main tables:

- `windows` – stores completed window aggregates.
- `late_events` – records events received after window closure.
- `temperature_alerts` – alert records created by the alert module.
- `temperature_state` – tracks temperature alert state.

## 11. Latency Measurement

The initial measurement was calculated using 18 completed windows.

| Metric | Result |
|---|---:|
| Windows measured | 18 |
| Average latency | 3,115.67 seconds |
| p50 latency | 90.028 seconds |
| p95 latency | 14,621.369 seconds |

**Measurement definition:** `processed_at - last_event_time` for each completed window.

These are initial window-level event-time-to-processing measurements, not direct dashboard rendering latency. The high average and p95 values should be interpreted in light of historical event timestamps and verified with a fresh simulator run.

## 12. Fault Tolerance and Recovery

The consumer uses manual offset commits and a consistent consumer group ID.

If the consumer stops, it can be restarted using:

```bash
python consumer.py
```

The broker and its data volume should be preserved during recovery.

The recovery demonstration should verify that pending events are processed and previously stored window records are not duplicated.

## 13. Testing

The project should be evaluated using the following tests:

1. Sensor event generation.
2. Real-time message consumption.
3. Five-minute window aggregation.
4. Watermark and late-event handling.
5. SQLite data storage.
6. Dashboard updates.
7. Sustained high-temperature alert.
8. Consumer restart and offset recovery.
9. Latency measurement.

Refer to the evidence folder for screenshots and test outputs.

## 14. Conclusion

The project demonstrates an IoT cold-chain monitoring pipeline integrating event streaming, event-time processing, late-event handling, persistent storage, temperature alerting and live visualization.

It provides a prototype for monitoring cold-room conditions and identifying potential temperature breaches.

## 15. Author

**Project:** Savanna Fresh Foods – Real-Time IoT Pipeline  
**Module:** Predictive Analytics & Decision Intelligence  
**Lab:** Lab 3 – Real-Time IoT Pipeline with Live Dashboard & SMS Alert  
**Repository:** [https://github.com/njorogegits/lab3-coldchain-pipeline.git]
