# Configure Amazon EC2 instance to use as Apache Kafka machine

This wiki delves into the integration of Amazon RDS, Amazon EC2, Apache Kafka, and AWS IAM within the project. Amazon RDS, a fully managed relational database service, stores data resembling information received by the Pinterest API. Amazon EC2 serves as the host for the Apache Kafka machine, while Kafka, with its high-throughput and fault-tolerant design, is utilised for building data pipelines.

The AWS IAM service ensures secure access control for AWS resources. The configuration of the EC2 instance as an Apache Kafka machine is meticulously explained, covering aspects such as setting up permissions, connecting to the EC2 instance, and installing necessary packages like Java and Kafka.

Additionally, the wiki outlines the steps for IAM authentication setup, including downloading the IAM MSK authentication package and configuring the CLASSPATH environment variable. The client EC2 machine is configured to use AWS IAM for authentication, enhancing security measures.

This wiki equips users with a detailed understanding of emulating Pinterest's data processing system through batch processing on the AWS Cloud. The combination of Amazon RDS, Amazon EC2, Apache Kafka, and AWS IAM forms a robust framework for handling large volumes of data systematically and efficiently, providing valuable insights for business intelligence, model training, and overall platform optimisation.

### Setting up permissions

> [!Note]
>
> The administrator created a `key pair parameter` for this project.

Within the `EC2` console:

- Select `Instances` from the left-hand panel.
- Identify and select the instance with the unique `` as supplied by AiCore.
- Under the `Details` tab, find the `Key pair assigned at launch`.
- For this walkthrough, it will be referred to as `KEY_PAIR_NAME`.

Within the `AWS Parameter Store` console:

- Find the specific `key pair parameter` associated with the EC2 instance.
- Select this `key pair parameter`; under the `Value` field, select `Show`. This will reveal the content of the `key pair`.
- Copy its entire value (including the `BEGIN` and `END` header)

Within the VSCode:

- Create a local `key pair` file ending in the `.pem` extension. This file will allow you to connect to the EC2 instance
- Paste the `key pair parameter` value into the `.pem` file
- Save the created file using the following naming format (replacing `KEY_PAIR_NAME` as described above): `KEY_PAIR_NAME.pem`

In the local machine terminal:

- Use the following command to set the appropriate permissions for the private key file to ensure it is only accessible by the owner:

    ```bash
    chmod 400 /path/to/KEY_PAIR_NAME.pem
    ```

> [!NOTE]
>
> The command `chmod` is used to change the ownership and permission. Linux has three types of ownership (`User`, `Group`, `Other`) and three types of permission (`Read`, `Write`, `Execute`).
>
> In the command `chmod 400`, the three digits are associated with:
>
> - 1st position shows ownership of `USER` === Here, 4
> - 2nd position shows ownership of `GROUP` === Here, 0
> - 3rd position shows ownership of `OTHER` === Here, 0
>
> The numbers represent:
>
> - 0=>`No permission`
> - 1=>`Excute`
> - 2=>`Write`
> - 3=>`Execute` + `Write`
> - 4=>`Read`
> - 5=>`Read` + `Execute`
> - 6=>`Read` + `Write`
> - 7=>`Read` + `Write` + `Execute`
>
> The command `chmod 400` therefore represents:
>
> - `READ` permission for `USER`
> - `NO` permission for `GROUP`
> - `NO` permission for `OTHER`

### Connect to the EC2 instance

In the local machine terminal:

- Use the `SSH` command to connect to the instance (replacing `/path/to/KEY_PAIR_NAME.pem` as described in [Setting up permissions](Walkthrough_part_1_EC2_Kafka#setting-up-permissions)):

    ```bash
    ssh -i "/path/to/KEY_PAIR_NAME.pem" ec2-user@public_dns_name
    ```

When accessing the `EC2` client using `SSH` for the first time, a message may be encountered about the authenticity of the host. This message is prompted because the `SSH` client does not recognise the remote host and wants to verify its authenticity to ensure secure communication.

Type `yes` to confirm and continue connecting. The key fingerprint will be stored in the `SSH` client's `known_hosts` file, and future connections to the same host will not prompt the same message.

If, during this process, the local machine is logged off the instance, just run the `ssh` command again to reconnect.

### Set up Kafka on the EC2 instance

The appropriate packages must be installed on the EC2 client machine to connect to the `IAM authenticated MSK cluster`.

On the client `EC2` machine:

- Install `Java 1.8.0` with the following command:

    ```bash
    sudo yum install java-1.8.0
    ```

- Install `Kafka 2.12-2.8.1` with the following command:

    ```bash
    wget https://archive.apache.org/dist/kafka/2.8.1/kafka_2.12-2.8.1.tgz  
    ```

- Extract the downloaded Kafka archive by running the following command:

    ```bash
    tar -xzf kafka_kafka_2.12-2.8.1.tar
    ```

- Running the following command will output the following image:

    ```bash
    cd /home/ec2-user/kafka_2.12-2.8.1
    ls -al
    ```

    ![Alt](README_Images/Kafka_Install.png)

### Setting up IAM authentication

Follow these additional steps to connect to a cluster that uses IAM authentication.

On the client `EC2` machine:

- Inside the `libs` folder, download the `IAM MSK authentication` package from Github using the following command:

    ```bash
    cd /home/ec2-user/kafka_2.12-2.8.1/libs
    wget https://github.com/aws/aws-msk-iam-auth/releases/download/v1.1.5/aws-msk-iam-auth-1.1.5-all.jar
    ```

### Setting up CLASSPATH environment variable

To ensure that the Amazon MSK IAM libraries are easily accessible to the Kafka client, regardless of the location from which commands are executed, the environment variable `CLASSPATH` needs to be set up.

On the client EC2 machine:

- To set up the `CLASSPATH` environment variable, use the following command:

    ```bash
    export CLASSPATH=/home/ec2-user/kafka_2.12-2.8.1/libs/aws-msk-iam-auth-1.1.5-all.jar
    ```

When opening a new session or restarting an `EC2` instance, any environment variables set in previous sessions will not persist. Therefore, to maintain the `CLASSPATH` environment variable across sessions, add the export command to the `.bashrc` file in the `ec2-user` home directory.

On the client `EC2` machine:

- Open `.bashrc` using the command:

    ```bash
    cd /home/ec2-user/
    nano ~/.bashrc
    ```

- Add the same export command to the `.bashrc` file:

    ```bash
    export CLASSPATH=/home/ec2-user/kafka_2.12-2.8.1/libs/aws-msk-iam-auth-1.1.5-all.jar
    ```

- Save the changes before exiting after the export command has been inserted into the `.bashrc`.
- After making changes to the `.bashrc` file, run the source command to apply the changes to the current session:

    ```bash
    source ~/.bashrc
    ```

- To verify if the `CLASSPATH` environment variable was correctly set, use the `echo` command to display its value:

    ```bash
    echo $CLASSPATH
    ```

- If the `CLASSPATH` was set correctly, this command will output the path assigned to it, which in this case is `/home/ec2-user/kafka_2.12-2.8.1/libs/aws-msk-iam-auth-1.1.5-all.jar`

### Configure Kafka client to use AWS IAM

Within the `IAM` console:

- Select `Roles` from the left-hand panel.
- Select the desired `ec2-access-role`.
- Note the `ARN` for the role.
- For this walkthrough, it will be referred to as `IAM_ARN`.

On the client `EC2` machine:

- To configure a Kafka client to use AWS `IAM` for authentication, create a `client.properties` file using the following command:

    ```bash
    cd /home/ec2-user/kafka_2.12-2.8.1/bin
    nano client.properties
    ```

- The `client.properties` file should contain the following (replacing `IAM_ARN` as described above):

    ```bash
    # Sets up TLS for encryption and SASL for authN.
    security.protocol = SASL_SSL

    # Identifies the SASL mechanism to use.
    sasl.mechanism = AWS_MSK_IAM

    # Binds SASL client implementation. Uses the specified profile name to look for credentials.
    sasl.jaas.config = software.amazon.msk.auth.iam.IAMLoginModule required awsRoleArn="IAM_ARN";

    # Encapsulates constructing a SigV4 signature based on extracted credentials.
    # The SASL client bound by "sasl.jaas.config" invokes this class.
    sasl.client.callback.handler.class = software.amazon.msk.auth.iam.IAMClientCallbackHandler
    ```

- Once the previous text has been inserted into the `client.properties` file, save the changes before exiting.
