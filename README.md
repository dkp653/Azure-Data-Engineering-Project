# Azure Data Engineering End-to-End Project

## 📌 Overview
This project demonstrates an end-to-end data pipeline using Azure services and Databricks, implementing Medallion Architecture and incremental data processing.

---

## 🛠️ Tech Stack
- Azure Data Factory (ADF)
- Azure Data Lake Storage (ADLS Gen2)
- Azure Databricks
- Azure SQL Database

---

## 📸 Architecture
![Architecture](Architecture/Architecture.png)

---

## 📊 Star Schema
![Star Schema](Architecture/star_schema.png)

---

## 🔄 Data Flow
GitHub API → ADF → Azure SQL → ADLS (Bronze) → Databricks (Silver, Gold) → Workflow

---

## ⚙️ Key Features
- Incremental data loading using watermark table  
- Medallion Architecture (Bronze, Silver, Gold)  
- SCD Type 1 implementation  
- Surrogate key generation  
- Star schema modeling  
- Parameterized pipelines  
- End-to-end orchestration using Databricks Workflows

Azure-Data-Engineering-Project/
│
├── RawData/
│ ├── SalesData.csv
│ └── IncrementalSales.csv
│
├── ADF/
│ ├── copydata_src_to_bronze.json
│ └── Incremental_Pipeline.json
│
├── Databricks/
│ ├── Notebooks/
│ │ ├── db_notebook.py
│ │ ├── silver_notebook.py
│ │ ├── gold_dim_branch.py
│ │ ├── gold_dim_dealer.py
│ │ ├── gold_dim_date.py
│ │ ├── gold_dim_model.py
│ │ └── gold_fact_sales.py
│ │
│ └── Workflows/
│ └── EndtoEndpipeline_workflow.json
│
├── sql/
│ ├── SalesData.sql
│ └── stored_procedure.sql
│
├── Architecture/
│ ├── Architecture.png
│ └── star_schema.png
│
├── screenshots/
└── README.md


---

## 🔄 ADF Pipelines

### Initial Load Pipeline
- Loads data from GitHub API into Azure SQL Database

![Initial Pipeline](Screenshots/Copydata_from_src_to_bronze.png)

### Incremental Load Pipeline
- Uses watermark logic to load only new data

![Incremental Pipeline](Screenshots/Incremental_Pipeline.png)

---

## 🧱 Medallion Architecture

**Bronze:** Raw data storage  

**Silver:** Data transformation  

**Gold:** Fact & Dimension tables  

---

## ⚙️ Databricks Workflow
- Orchestrated execution: Silver → Dimensions → Fact  
- Dependency-based execution

![Workflow](Screenshots/workflow.png)

---

## 📊 Sample Analysis

### Total Units Sold by Branch (Year-wise)
- Identifies top-performing branches based on sales volume  

![Units Sold](Screenshots/total_units_sold_branch_year.png)

---

## ⏱️ Incremental Load Tracking

**Before Load**  
![Before](Screenshots/watermark_before_load.png)

**After Load**  
![After](Screenshots/watermark_after_load.png)

---

## 🔐 Data Governance & Security
- Unity Catalog for centralized governance  
- Storage credentials and external locations configured  
- Secure access between Databricks and ADLS  

---

## 🧠 Learnings
- Built end-to-end data pipeline using Azure & Databricks  
- Implemented incremental data processing  
- Designed star schema for analytics  
- Orchestrated workflows for automation  

---

