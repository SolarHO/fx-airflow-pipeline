\# FX Airflow Pipeline



\## 프로젝트 개요



Apache Airflow와 Apache Spark를 활용한 환율 데이터 배치 처리 및 예측 파이프라인 구축 프로젝트입니다.



기존 Kafka 기반 실시간 환율 예측 프로젝트를 Batch Processing 방식으로 재설계하고, 다중 DAG 기반의 데이터 오케스트레이션과 분산 데이터 처리 기술을 학습하는 것을 목표로 합니다.



\## 프로젝트 목표



\- Apache Airflow 기반 Multi-DAG 파이프라인 구축

\- Apache Spark 및 PySpark 기반 ETL 구현

\- MinIO와 Parquet를 활용한 데이터 저장 및 관리

\- PostgreSQL 기반 Data Warehouse 구축

\- 환율 예측 모델 학습 및 평가 자동화

\- Pandas와 Spark의 데이터 처리 성능 비교

\- 데이터 파이프라인 장애 처리 및 복구 전략 학습



\## 기술 스택



| Category | Technology | Status |

|---|---|---|

| Orchestration | Apache Airflow 3.3.1 | Configured |

| Executor | LocalExecutor | Configured |

| Database | PostgreSQL 16 | Configured |

| Infrastructure | Docker, Docker Compose, WSL2 | Configured |

| Language | Python 3.12, SQL | Configured |

| Data Processing | Apache Spark, PySpark, Pandas | Planned |

| Object Storage | MinIO, Parquet | Planned |

| Forecasting | DLinear, LSTM, GRU, ARIMA | Planned |

| Visualization | Apache Superset | Planned |

| Testing | Pytest | Planned |



\## Architecture (Planned)



```mermaid

flowchart TD

&#x20;   API\[Exchange Rate API] --> ING\[Ingestion DAG]

&#x20;   ING --> RAW\[MinIO - Bronze]

&#x20;   RAW --> ETL\[ETL DAG - PySpark]

&#x20;   ETL --> SILVER\[MinIO - Silver / Parquet]

&#x20;   ETL --> DW\[PostgreSQL - Gold]

&#x20;   DW --> FORECAST\[Forecast DAG]

&#x20;   FORECAST --> PRED\[Prediction Results]

&#x20;   PRED --> EVAL\[Evaluation DAG]

&#x20;   DW --> BI\[Apache Superset]

&#x20;   PRED --> BI

&#x20;   EVAL --> BI

```



\## Local Development Environment



\- OS: Windows + WSL2

\- CPU: AMD Ryzen 5 7500F (6 Cores / 12 Threads)

\- RAM: 32GB

\- Docker Memory: 15.43 GiB

\- Cloud Infrastructure: Not required



\## Airflow Infrastructure

![Airflow Initial Dashboard](docs/images/airflow-initial-dashboard.png)

\- Airflow API Server

\- Airflow Scheduler

\- Airflow DAG Processor

\- Airflow Triggerer

\- LocalExecutor

\- PostgreSQL Metadata Database



\## Getting Started



1\. Configure environment variables using `.env.example`.

2\. Generate secure values for the PostgreSQL password, Fernet key, JWT secret, and API secret.

3\. Start the infrastructure.



```bash

docker compose pull

docker compose up -d postgres

docker compose up airflow-init

docker compose up -d

```



4\. Check service status.



```bash

docker compose ps -a

```



5\. Access Airflow UI.



http://localhost:8080



\## Development Roadmap



\- \[x] Phase 0. Local Development Environment

\- \[ ] Phase 1. Airflow Fundamentals

\- \[ ] Phase 2. Ingestion DAG

\- \[ ] Phase 3. Spark Fundamentals

\- \[ ] Phase 4. ETL DAG

\- \[ ] Phase 5. Forecast DAG

\- \[ ] Phase 6. Evaluation DAG

\- \[ ] Phase 7. Performance Benchmark and Failure Recovery

\- \[ ] Phase 8. Documentation and Visualization



\## Development Log



\### 2026-12-03 — Initial Infrastructure Setup



\- Configured Docker Compose with Airflow 3.3.1 and PostgreSQL 16.

\- Configured LocalExecutor and task concurrency settings.

\- Resolved Docker Compose environment variable interpolation warnings.

\- Successfully initialized the Airflow Metadata Database.

\- Verified 71 metadata tables in PostgreSQL.

\- Verified Airflow service health and UI accessibility.

\- Measured baseline container memory usage of approximately 1.16 GiB.

