# Ride-Sharing Data Warehouse (Airflow, dbt-oss, Supabase & GitHub Actions)

An end-to-end, containerized **Ride-Sharing Data Warehouse** built with **Apache Airflow**, **dbt-oss (PostgreSQL)**, **Docker**, and **Supabase**, with an automated **GitHub Actions CI/CD** pipeline for code linting, dbt parsing, and live data quality testing.

---

## Architecture Overview

```text
[ERP Settlements / Weather / Rides Data]
                  │
                  ▼
      Apache Airflow (Docker)
                  │
                  ▼
      Supabase PostgreSQL (Bronze)
                  │
                  ▼
     dbt-oss (Staging → Snapshots → Marts)
                  │
                  ▼
   GitHub Actions CI/CD (flake8, dbt parse, dbt test)