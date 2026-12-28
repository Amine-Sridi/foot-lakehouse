# Sqoop 1.4.7 sur la meme base Hadoop que le cluster (aucune grosse image en plus).
FROM bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
ADD https://archive.apache.org/dist/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz /tmp/sqoop.tgz
RUN tar -xzf /tmp/sqoop.tgz -C /opt && mv /opt/sqoop-1.4.7.bin__hadoop-2.6.0 /opt/sqoop && rm /tmp/sqoop.tgz
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/sqoop/lib/
# Sqoop 1.4.7 a encore besoin de commons-lang 2, absent de Hadoop 3.
ADD https://repo1.maven.org/maven2/commons-lang/commons-lang/2.6/commons-lang-2.6.jar /opt/sqoop/lib/
ENV SQOOP_HOME=/opt/sqoop HADOOP_COMMON_HOME=/opt/hadoop-3.2.1 HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1 \
    PATH=/opt/sqoop/bin:/opt/hadoop-3.2.1/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin LANG=C.UTF-8
HEALTHCHECK NONE
