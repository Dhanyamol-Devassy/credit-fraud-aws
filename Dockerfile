FROM apache/airflow:2.9.1-python3.9

USER root

# Install Java 17
RUN apt-get update &&     apt-get install -y openjdk-17-jdk curl &&     apt-get clean &&     rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Spark & Hadoop JARs
ENV SPARK_VERSION=3.4.1
ENV HADOOP_VERSION=3.3.4

RUN mkdir -p /opt/spark/jars &&     curl -o /opt/spark/jars/hadoop-aws.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar &&     curl -o /opt/spark/jars/aws-java-sdk-bundle.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.1026/aws-java-sdk-bundle-1.11.1026.jar

USER airflow
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt
