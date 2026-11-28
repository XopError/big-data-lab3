# Используем Ubuntu как основу — в нём есть apt-get
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
ENV HADOOP_VERSION=3.3.6
ENV HADOOP_HOME=/opt/hadoop
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

# Устанавливаем Java, Python, pip и утилиты
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-11-jdk \
        python3 \
        python3-pip \
        curl \
        wget \
        procps \
        ca-certificates && \
    rm -rf /var/lib/apt/lists/*

RUN ln -s /usr/bin/python3 /usr/local/bin/python

# Скачиваем и распаковываем Hadoop
RUN wget -q https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz && \
    tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /opt && \
    mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME} && \
    rm hadoop-${HADOOP_VERSION}.tar.gz

# Устанавливаем PySpark
RUN pip3 install --no-cache-dir pyspark==3.5.1

# Создаём пользователя hadoop (если нужно) и каталоги для HDFS
RUN useradd -m -s /bin/bash hadoop && \
    mkdir -p /home/hadoop/hdfs/name /home/hadoop/hdfs/data /home/hadoop/hdfs/tmp && \
    chown -R hadoop:hadoop /home/hadoop/hdfs

# Копируем конфиги и скрипт запуска
COPY core-site.xml hdfs-site.xml ${HADOOP_HOME}/etc/hadoop/
COPY start-lab3.sh /usr/local/bin/start-lab3.sh
RUN chmod +x /usr/local/bin/start-lab3.sh

USER hadoop

CMD ["/usr/local/bin/start-lab3.sh"]
