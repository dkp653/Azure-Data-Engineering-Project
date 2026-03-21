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
├── RawData/
├── ADF/
├── Databricks/
├── sql/
├── Architecture/
├── screenshots/
└── README.md


---

## 🔄 ADF Pipelines

- Initial pipeline loads data from GitHub API into Azure SQL
- Incremental pipeline processes only new data using watermark logic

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

## ⏱️ Incremental Data Load

- Implemented incremental loading using a watermark table
- The pipeline retrieves the last processed date and current date dynamically
- Only new data between these dates is loaded into the Bronze layer
- Watermark table is updated after each successful run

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

