# 💱 Frankfurter Exchange Rates Airflow Pipeline

A lightweight local Data Engineering project demonstrating **Apache Airflow** orchestration and **PostgreSQL** integration. 

This template uses `LocalExecutor` (4 containers) instead of the official heavy `CeleryExecutor` (7+ containers), saving significant RAM for local development.

## 🏗️ Architecture & Workflow

```mermaid
graph LR
    A[Frankfurter API] -->|Extract| B(fetch_exchange_rates)
    B -->|XCom| C(validate_rates)
    C -->|XCom| D(load_rates)
    D -->|PostgresHook| E[(PostgreSQL)]
```

## 📸 Project Screenshots

### Airflow Pipeline Execution
![Airflow DAG](images/airflow_dag.png)

### Database Output (DBeaver)
![DBeaver Output](images/dbeaver_output.png)

## 🛠️ Tech Stack

| Component | Technology | Purpose |
| :--- | :--- | :--- |
| **Orchestration** | Apache Airflow 3.4.0 | Scheduling & Task Management |
| **Database** | PostgreSQL 16 | Metadata storage & Raw Data sink |
| **Containerization** | Docker & Docker Compose | Environment isolation |
| **Language** | Python 3 | API requests & Data validation |

## 📂 Project Structure

```text
Learn_Airflow/
├── .env                     # Environment variables (Fernet Key)
├── docker-compose.yaml      # Lightweight Airflow + Postgres stack
├── dags/                    # DAG definitions
│   └── frankfurter_pipeline.py
├── logs/                    # Auto-generated task logs
├── config/                  # Airflow configs
└── plugins/                 # Custom Airflow plugins
```

## 🚀 Quick Start

**1. Setup Environment Variables**
Create a `.env` file in the root directory (copy `.env.example`):
```env
AIRFLOW_UID=50000
FERNET_KEY=zJwXb8q2N2xY4eR5tY6uI7oP8aS9dF0gH1jK2lZ3mN4=
```

**2. Start the Stack**
```bash
docker compose up -d
```

**3. Access the UI**
* **URL:** `http://localhost:8080`
* **User:** `admin`
* **Password:** `admin`

## 🗄️ Database Connections

Because Docker isolates the network, you must connect differently depending on your entry point:

### 1. From your Host Machine (e.g., DBeaver)
| Setting | Value |
| :--- | :--- |
| **Host** | `localhost` |
| **Port** | `5433` *(Mapped to avoid conflicts)* |
| **DB/User/Pass** | `airflow` |

### 2. From Airflow UI (Admin > Connections)
| Setting | Value |
| :--- | :--- |
| **Host** | `postgres` *(Internal Docker service name)* |
| **Port** | `5432` *(Internal container port)* |
| **DB/User/Pass** | `airflow` |
| **Connection ID** | `my_postgres_conn` |

## ⚙️ The DAG (`frankfurter_pipeline.py`)

1. **Extract (`fetch_exchange_rates`)**: Hits the `api.frankfurter.dev` API for EUR -> USD, INR, GBP.
2. **Validate (`validate_rates`)**: Ensures no null values or missing schema keys exist in the API response.
3. **Load (`load_rates`)**: Uses `PostgresHook` to create the table (if missing) and perform a bulk insert into the `raw_exchange_rates` table.

## 📦 Useful Commands

| Action | Command |
| :--- | :--- |
| Start stack | `docker compose up -d` |
| Stop stack (keeps data) | `docker compose down` |
| Stop & wipe all data | `docker compose down -v` |
| Check status | `docker compose ps` |
| View scheduler logs | `docker compose logs -f airflow-scheduler` |
> ⚠️ `docker compose down -v` deletes the PostgreSQL data volume. Use it only when you intentionally want to erase the stored database data.

---
## 🔐 GitHub Safety

Commit `.env.example`, but **do not commit `.env`**. A simple `.gitignore` should include:

```gitignore
.env
logs/
__pycache__/
*.pyc
postgres-db-volume/
```

The `.env.example` can contain:

```env
AIRFLOW_UID=50000
FERNET_KEY=
```

---

## 🎯 Next Step

Once Airflow is running, place your Python DAG file in the `dags/` folder, create the PostgreSQL connection in the Airflow UI, and trigger the DAG.

**Configure → Start → Connect → Build → Run.** Happy learning! 🐍