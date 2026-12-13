# Fabric e-commerce data platform

End-to-end batch data platform on Microsoft Fabric for an e-commerce business: ingestion from multiple sources, a medallion lakehouse, a warehouse star schema, Power BI and CI/CD.

> **Status:** in progress. Built step by step as a portfolio project and as preparation for DP-700 (Fabric Data Engineer Associate).

## Architecture

```mermaid
flowchart TD
    A[Source systems<br/>Azure SQL, REST API, CSV files] --> B[Data Factory pipelines<br/>full and incremental loads]
    B --> C[lh_bronze lakehouse<br/>raw, append only]
    C -->|PySpark notebooks| D[lh_silver lakehouse<br/>clean, deduplicated, quarantine]
    D -->|T-SQL procedures| E[wh_gold warehouse<br/>star schema, SCD type 2]
    E --> F[Power BI<br/>Direct Lake model and report]
```

Across all layers: CI/CD with GitHub (dev to prod), monitoring and alerts, and role-based security.

## Design decisions

| Layer | Item | Why |
| --- | --- | --- |
| Bronze | Lakehouse | Holds raw files and tables; append-only so any layer can be rebuilt without calling the sources again |
| Silver | Lakehouse | PySpark for cleaning and deduplication; failed rows go to a quarantine table with a reason |
| Gold | Warehouse | T-SQL star schema with SCD type 2 and transactions, for SQL-first BI teams |
| Reporting | Power BI, Direct Lake | Reads gold directly from OneLake, with no extra copy of the data |

## Tech stack

Microsoft Fabric (Data Factory, Lakehouse, Warehouse, Power BI), PySpark, T-SQL, Azure SQL Database, GitHub Actions.

## Progress

- [x] Phase 0: preparation (Azure setup, repo, architecture)
- [ ] Phase 1: source systems
- [ ] Phase 2: Fabric setup
- [ ] Phase 3: ingestion
- [ ] Phase 4: transformation
- [ ] Phase 5: warehouse and reporting
- [ ] Phase 6: orchestration and monitoring
- [ ] Phase 7: security and governance
- [ ] Phase 8: CI/CD
