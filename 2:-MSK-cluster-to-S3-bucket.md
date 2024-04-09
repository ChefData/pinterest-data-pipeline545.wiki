# Connect a MSK cluster to a S3 bucket

Amazon MSK, a fully managed and scalable streaming platform, simplifies the deployment and management of Apache Kafka clusters. The walkthrough demonstrates how MSK Connect facilitates the creation of connectors to seamlessly move data between Kafka clusters and external systems such as S3. Integrating AWS services, including IAM for access control, ensures a secure and efficient data processing pipeline.

Amazon S3, as an object storage service, plays a pivotal role in this project by providing a dedicated space for storing data. The walkthrough details the creation of Kafka topics, custom plugins with MSK Connect, and connectors to export data from Kafka topics to S3 objects. The Confluent.io Amazon S3 Connector enhances the flexibility of exporting data in various formats such as JSON, Avro, or Bytes.

By following this wiki, users can replicate and adapt the Pinterest data pipeline project to meet their specific requirements, fostering a deeper insight into the world of batch data processing on AWS.

## Create Kafka topics

Within the `MSK` Console:

- Select `Clusters` from the left-hand panel
- Select the desired cluster
![Alt](README_Images/MSK_Clusters_client_info.png)
- Click the `View client information` button
- Take note of the `Bootstrap servers` string under `Private endpoint (single-VPC)`
  - The bootstrap brokers' string will contain the number of brokers provisioned when creating the cluster
  - For this walkthrough, it will be referred to as `BOOTSTRAP_SERVER_STRING`
- Take note of the `Apache ZooKeeper connection` string under `Plaintext`
  - The Zookeeper connection string contains the host:port pairs, each corresponding to a Zookeeper server
  - The cluster might have two sets of connection strings: Plaintext and TLS. Apache Kafka communicates in PLAINTEXT by default, meaning all data is sent in the clear. To encrypt communication, you can use Transport Layer Security (TLS).
  - For this walkthrough, it will be referred to as `ZOOKEEPER_CONNECTION_STRING`

In the `EC2` client machine:

To create the three topics, run the following commands (replacing `BOOTSTRAP_SERVER_STRING` as described above and replacing `USER_ID` as supplied by AiCore):

- For the Pinterest data

    ```bash
    cd /home/ec2-user/kafka_2.12-2.8.1/bin
    ./kafka-topics.sh --bootstrap-server BOOTSTRAP_SERVER_STRING --command-config client.properties --create --topic USER_ID.pin
    ```

- For the geolocation data

    ```bash
    cd /home/ec2-user/kafka_2.12-2.8.1/bin
    ./kafka-topics.sh --bootstrap-server BOOTSTRAP_SERVER_STRING --command-config client.properties --create --topic USER_ID.geo
    ```

- For the user data

    ```bash
    cd /home/ec2-user/kafka_2.12-2.8.1/bin
    ./kafka-topics.sh --bootstrap-server BOOTSTRAP_SERVER_STRING --command-config client.properties --create --topic USER_ID.user
    ```

## Create a custom plugin with MSK Connect

In the `S3` console:

- Find the bucket associated with the `USER_ID`.
  - During this project, the bucket name had the following format (replacing `USER_ID` as supplied by AiCore): `user-USER_ID-bucket`
- Take note of the bucket name
  - For this walkthrough, it will be referred to as `BUCKET_NAME`

The `Confluent.io Amazon S3 Connector` is a sink connector that exports data from Kafka topics to S3 objects in either `JSON`, `Avro` or `Bytes` format.

In the `EC2` client machine:

- Run the following command to download the `Confluent.io Amazon S3 Connector` and copy it to the `S3 bucket` (replacing `BUCKET_NAME` as described above):

  ```bash
  # assume admin user privileges
  sudo -u ec2-user -i
  # create a directory where we will save our connector
  mkdir kafka-connect-s3 && cd kafka-connect-s3
  # Download connector from Confluent
  wget https://d1i4a15mxbxib1.cloudfront.net/api/plugins/confluentinc/kafka-connect-s3/versions/10.0.3/confluentinc-kafka-connect-s3-10.0.3.zip
  # Copy the connector to our S3 bucket
  aws s3 cp ./confluentinc-kafka-connect-s3-10.0.3.zip s3://BUCKET_NAME/kafka-connect-s3/
  ```

In the `S3` console:

- Open the bucket associated with the `USER_ID`.
- Open the newly created folder `kafka-connect-s3/`
- Select the zip file and copy the `S3 URI`

In the `MSK` console:

- Select `Customised plugins` under the `MSK Connect` section on the left side of the console
- Choose `Create custom plugin`
- Paste the `S3 URI` for the zip file
- Create a custom plugin with the following name: `USER_ID-plugin`

## Create a connector with MSK Connect

> [!NOTE]
>
> For this project, the AWS account only had permission to create a connector with the following name: `USER_ID-connector`

In the `MSK` console:

- Select `Connectors` under the `MSK Connect` section on the left side of the console
- Choose `Create connector`
- In the list of `plugins`, select the newly created plugin, and then click `Next`.
- Then choose the `pinterest-msk-cluster` from the `cluster` list.
- To ensure that data going through the three previously created Kafka topics will get saved to the `S3 bucket`, paste the following configuration in the `Connector configuration settings` (replacing `BUCKET_NAME` as described in [Create a custom plugin with MSK Connect](Walkthrough_Batch_Processing_part_.md#create-a-custom-plugin-with-msk-connect) and replacing `USER_ID` as supplied by AiCore):

    ```bash
    connector.class=io.confluent.connect.s3.S3SinkConnector
    # same region as our bucket and cluster
    s3.region=us-east-1
    flush.size=1
    schema.compatibility=NONE
    tasks.max=3
    # Include terminology of the topic name, given here as an example will read all data from topic names starting with msk.topic...
    topics.regex=USER_ID.*
    format.class=io.confluent.connect.s3.format.json.JsonFormat
    partitioner.class=io.confluent.connect.storage.partitioner.DefaultPartitioner
    value.converter.schemas.enable=false
    value.converter=org.apache.kafka.connect.json.JsonConverter
    storage.class=io.confluent.connect.s3.storage.S3Storage
    key.converter=org.apache.kafka.connect.storage.StringConverter
    s3.bucket.name=BUCKET_NAME
    ```

- Change the `Connector capacity type` to `Provisioned`; ensure both the `MCU count per worker` and `Number of workers` are set to `1`
- Change `Worker Configuration` to `Use a customised configuration`, then pick `confluent-worker`
- Under `Access permissions` select the `IAM role` previously created: the role has the following format `USER_ID-ec2-access-role`
- Leave the rest of the configurations as default.
- Skip the rest of the pages.

Once the connector is up and running, it can be seen in the `Connectors` tab in the `MSK` console.

Now that the `plugin-connector pair` has been built, data passing through the `IAM authenticated cluster` will be automatically stored in the designated `S3 bucket` in a newly created folder called `topics`.
