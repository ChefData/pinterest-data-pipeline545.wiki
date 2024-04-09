Welcome to the pinterest-data-pipeline545 wiki!

Pinterest crunches billions of data points daily to decide how to provide more value to its users.

This walkthrough will describe using the AWS Cloud to emulate Pinterest's data processing system. This walkthrough will explain the following:

- [Part 1](1:-Configure-Amazon-EC2-instance-to-use-as-Apache-Kafka-machine) will describe how to configure a `EC2 Kafka client`.
- [Part 2](Walkthrough_part_2_MSK_S3) will describe how to connect an `MSK cluster` to an `S3 bucket`.
- [Part 3](Walkthrough_part_3_API) will describe configuring an `API` in `API Gateway`.
- [Part 4](Walkthrough_part_4_ETL_Databricks) will describe how to read, clean and query data on `Databricks`.
- [Part 5](Walkthrough_part_5_Airflow) will describe how to orchestrate `Databricks` Workloads on `MWAA`.
- [Part 6](Walkthrough_part_6_Streaming) will describe how to send streaming data to `Kinesis` and read this data in `Databricks`.
