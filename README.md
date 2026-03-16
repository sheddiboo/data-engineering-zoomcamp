# Data Engineering Zoomcamp 🚀

This repository contains my coursework, projects, and homework solutions for the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp) provided by DataTalksClub. 

Rather than using the default Google Cloud Platform (GCP) stack taught in the course, **I successfully adapted and deployed the entire curriculum on Amazon Web Services (AWS)**. Over the course of this bootcamp, I built end-to-end data pipelines, managed cloud infrastructure, orchestrated complex workflows, and processed both batch and real-time streaming data.

## 🛠️ Core Technologies & Tools
Throughout the modules, I gained hands-on experience with a modern data engineering stack:
* **Cloud & IaC:** Amazon Web Services (AWS), Terraform
* **Containerization:** Docker, Docker Compose
* **Workflow Orchestration:** Kestra
* **Data Warehousing:** Amazon Athena, Amazon S3, PostgreSQL
* **Analytics Engineering:** dbt (data build tool), DuckDB, Bruin
* **Batch Processing:** Apache Spark (PySpark)
* **Stream Processing:** Kafka, Redpanda, Apache Flink (PyFlink)

---

## 📚 Course Syllabus & Repository Navigation

Here is a breakdown of the concepts covered and implemented in this repository:

### [Module 1: Containerization and Infrastructure as Code](./module_1)
* Containerized data ingestion scripts and PostgreSQL databases using Docker.
* Provisioned AWS infrastructure (S3 buckets and IAM roles) using Terraform.

### [Module 2: Workflow Orchestration](./module_2)
* Implemented Data Lakes and structured workflow orchestration using Kestra.
* Automated data ingestion and scheduled recurring pipeline runs to AWS S3.

### [Workshop 1: Data Ingestion]
* Built scalable API reading pipelines.
* Handled data normalization and implemented incremental loading strategies.

### [Module 3: Data Warehousing](./module_3)
* Loaded and queried massive datasets using Amazon Athena and S3.
* Optimized query performance and costs using Partitioning and Clustering best practices.

### [Module 4: Analytics Engineering](./module_4)
* Applied Analytics Engineering principles and Data Modeling techniques.
* Used dbt with DuckDB and AWS Athena to transform raw data into analytics-ready models.
* Implemented testing, documentation, and automated deployment strategies.

### [Module 5: Data Platforms](./module_5)
* Built end-to-end data pipelines using Bruin.
* Managed data ingestion, complex transformations, and enforced data quality checks.
* Deployed pipelines seamlessly to the cloud.

### [Module 6: Batch Processing](./module_6)
* Deployed Apache Spark for large-scale batch processing.
* Manipulated data using Spark DataFrames and Spark SQL.
* Explored the under-the-hood internals of distributed processing, including GroupBy and Join mechanics.

### [Module 7: Streaming](./module_7)
* Built real-time streaming architectures using Apache Kafka (and Redpanda).
* Developed Kafka Producers and Consumers in Python.
* Executed stream processing, windowing functions (Tumbling/Session), and live aggregations using PyFlink and KSQL.


---
*Course provided by [DataTalksClub](https://datatalks.club/).*