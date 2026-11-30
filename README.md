# Real-Time Big Data Analytics for Telecom

A real-time data pipeline that analyzes telecom customer data (call volume, daily charges, churn) using **Apache Kafka**, **PySpark Structured Streaming** and **MySQL**, with visualizations in **Matplotlib**.

> Academic project (PFA – Projet de Fin d'Année), ENSA Marrakech.

## Overview

Customer records are published to Kafka topics. PySpark Structured Streaming jobs consume them in real time, compute indicators, and store the results in MySQL (or CSV) so they can be visualized and used for customer analysis.

```
Telecom data ──► Kafka topics ──► PySpark Structured Streaming ──► MySQL / CSV ──► Matplotlib
               (calls, chargedata,      (aggregations,
                churn)                   categorization)
```

## Features

| Script | Kafka topic | What it does | Output |
|---|---|---|---|
| `callsprocessing.py` | `calls` | Computes the remaining calls for each customer (quota of 1,000 calls − daily calls) | CSV |
| `callsmysql.py` | `calls` | Same computation, written to the database | MySQL table `charge` |
| `pfa.py` | `chargedata` | Computes the average daily charge in real time | MySQL table `average` |
| `test.py` | `chargedata` | Classifies customers as *Under avg* / *in avg* / *Above avg* (±20% around the average) and counts each group | MySQL table `charge` |
| `testmysql.py` | `chargedata` | Compares each charge to the average stored in MySQL | MySQL table `percentage_data` |
| `churnmysql.py` | `churn` | Counts churned vs. retained customers in real time | MySQL table `churn_counts` |
| `view.py` | – | Scatter plot of remaining calls per customer | Matplotlib chart |

## Tech stack

- **Streaming:** Apache Kafka
- **Processing:** Apache Spark 3.1 (PySpark Structured Streaming)
- **Storage:** MySQL (JDBC connector)
- **Visualization:** Pandas, Matplotlib
- **Language:** Python

## Getting started

### Prerequisites
- Python 3, Java 8/11
- Apache Spark 3.1.x and PySpark
- Apache Kafka running on `localhost:9092`
- MySQL running on `localhost:3306`, with the databases `pfa` and `test`
- MySQL Connector/J 8.0 (`.jar`)

### Configuration
In each script, update:
- the MySQL `user` and `password`
- the path to the MySQL connector `.jar` (`spark.driver.extraClassPath`)

### Run
1. Start Zookeeper and Kafka, then create the topics:
   ```bash
   kafka-topics.sh --create --topic calls --bootstrap-server localhost:9092
   kafka-topics.sh --create --topic chargedata --bootstrap-server localhost:9092
   kafka-topics.sh --create --topic churn --bootstrap-server localhost:9092
   ```
2. Launch a streaming job, for example:
   ```bash
   spark-submit pfa.py
   ```
3. Send data to the topic (each message: `value;...`, separated by semicolons).
4. Check the results in MySQL, or visualize them:
   ```bash
   python view.py
   ```

## What I learned

- Building a real-time pipeline with Kafka and Spark Structured Streaming
- Writing streaming results to a relational database with `foreachBatch` and JDBC
- Managing checkpoints and output modes (`complete`, `append`) in Spark

## Author

**Hafssa Hamidi** – Software engineer (ENSA Marrakech), M2 student at Université de Lorraine
[LinkedIn](https://www.linkedin.com/in/hafssa-hamidi-0a7593204)
