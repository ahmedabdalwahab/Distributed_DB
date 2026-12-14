# Distributed Ticket Booking System (Distributed Database Systems)

A fault-tolerant **Distributed Ticket Booking System** built on a **3-node CockroachDB `v23.1.28` cluster** behind **HAProxy `3.4`**, using a **Flask + Psycopg 3 REST API** and **Locust** load testing.

## Repository Contents

- [`dist-db-project/`](dist-db-project/) — Full source code, CockroachDB schema & seed SQL, Docker Compose cluster config, HAProxy config, Locust load tests, and concurrency/failover stress test scripts (see [`dist-db-project/README.md`](dist-db-project/README.md) for quick-start instructions)
- [`Dist_DB_Project_Report.pdf`](Dist_DB_Project_Report.pdf) — Complete project report including Architecture, Chen ERD, Relational Database Schema, Locust & Stress Test results, and Challenges & Solutions
- [`Dist DB Final Project.pdf`](Dist%20DB%20Final%20Project.pdf) — Project specification
- [`requirements.txt`](requirements.txt) — Python dependencies (`psycopg[binary]`, `psycopg_pool`, `locust`)
