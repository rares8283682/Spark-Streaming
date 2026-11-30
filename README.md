# Lab — Introduction to Spark Streaming

This lab is your **first hands-on introduction to Spark Structured Streaming**.

You will build a simple **Kafka → Spark Streaming pipeline** and apply basic transformations on streaming data.
The goal is to understand how Spark processes streams.


---

## Learning Objectives

By the end of this lab, you should be able to:

- Connect Spark Streaming to Kafka
- Read data continuously from a Kafka topic
- Understand what a streaming DataFrame is
- Apply simple transformations on streaming data
- Write streaming results to an output sink

---

## Concepts Covered

This lab focuses only on the following concepts:

- Kafka → Spark Streaming pipeline
- Spark Structured Streaming
- Streaming DataFrames
- Micro-batch execution model
- Basic transformations (`select`, `filter`)
- Writing streaming outputs


---

# Lab Overview

You will progressively build a streaming application that:

1. Reads events from a Kafka topic
2. Processes them using Spark Streaming
3. Writes the results continuously to an output sink

This lab builds directly on your previous Kafka labs.

---

## Requirements

Make sure you have:

- Docker
- Python 3.9+
- Kafka running via Docker
- Apache Spark available (local or Docker)

---

##  Lab Tasks

### 🔹 Task 1 — Start Kafka and Spark

- Start Kafka using Docker
- Start Spark
- Verify that both systems are running correctly

Goal: understand that **Kafka and Spark are two separate systems**.

---

### 🔹 Task 2 — Create a Spark Streaming Application

- Create a Spark session
- Configure Spark for streaming
- Prepare your application structure

Observe how Spark Streaming applications differ from batch applications.

---

### 🔹 Task 3 — Read Data from Kafka

- Connect Spark Streaming to a Kafka topic
- Read messages as a streaming DataFrame
- Inspect the schema of the streaming DataFrame

Key observation:
Kafka messages appear as rows with binary `key` and `value` columns.

---

### 🔹 Task 4 — Parse and Inspect the Stream

- Convert Kafka message values from bytes to strings
- Inspect incoming events
- Print the stream to the console

First insight:
Spark does not know or care where the data comes from once it is in a DataFrame.

---

### 🔹 Task 5 — Filter the Stream

- Apply one or more filter conditions
- Keep only events that match a criterion

Examples:
- Messages containing a specific keyword
- JSON events with a numeric field above a threshold

Key idea:
Transformations in Spark Streaming are the same as in batch Spark.

---

### 🔹 Task 6 — Write Streaming Results

- Write the processed stream to an output sink:
  - Console
  - Memory
  - File sink
- Observe continuous output over time

Notice how Spark processes data in **micro-batches**.

---

## Reflection Questions

Answer the following questions after completing the lab:

- How is Spark Streaming different from a Kafka consumer?
- What role does Kafka play in this pipeline?
- What role does Spark play?
- Why separate data storage (Kafka) from computation (Spark)?

---

## Expected Outcome

After this lab, you should:

- Have a working Kafka → Spark Streaming pipeline
- Understand Spark Streaming at a high level
- Be comfortable reading and transforming streaming data


---

## Reflection Questions & Answers

1. **How is Spark Streaming different from a Kafka consumer?**
   - A standard Kafka consumer processes **one message at a time** in an imperative Python loop (`for msg in consumer:`), where you manually track state, parsing, and commits.
   - Spark Structured Streaming treats the stream as an **unbounded, continuously growing table** and processes incoming records in **micro-batches**, allowing you to run declarative DataFrame/SQL operations (`select`, `filter`, `groupBy`, window aggregations) across distributed workers with built-in fault tolerance and checkpointing.

2. **What role does Kafka play in this pipeline?**
   - Kafka acts as the **durable, decoupled ingestion and storage layer (message buffer)**. It safely stores incoming transaction events on disk, handles backpressure if Spark slows down or restarts, and allows multiple independent consumers or Spark jobs to read the same stream.

3. **What role does Spark play?**
   - Spark acts as the **distributed computation and transformation engine**. It pulls micro-batches from Kafka, deserializes and structures the raw bytes into typed DataFrames, filters/transforms the data, and writes the results to output sinks (console, memory, or storage).

4. **Why separate data storage (Kafka) from computation (Spark)?**
   - **Independent scaling:** You can scale Kafka brokers for higher ingestion/retention independently from scaling Spark executors for heavier transformations.
   - **Fault isolation & replayability:** If the Spark job crashes or its logic changes, the raw data remains safely stored in Kafka and can be replayed without losing events.
   - **Multiple consumers:** Other microservices or analytics jobs can consume the exact same Kafka topic concurrently without interfering with Spark.
