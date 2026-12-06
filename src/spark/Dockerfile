FROM apache/spark:3.5.5

USER root

RUN pip install --no-cache-dir \
    pymongo==4.6.1 \
    psycopg2-binary==2.9.9 \
    pymysql==1.1.0 \
 && mkdir -p /tmp/.ivy2/cache /tmp/.ivy2/jars \
 && printf 'from pyspark.sql import SparkSession\ns = SparkSession.builder.master("local[1]").appName("prefetch").getOrCreate()\ns.stop()\n' > /tmp/prefetch.py \
 && IVY_HOME=/tmp/.ivy2 /opt/spark/bin/spark-submit \
      --master local[1] \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
      /tmp/prefetch.py \
 && cp /tmp/.ivy2/jars/*.jar /opt/spark/jars/ \
 && rm -rf /tmp/.ivy2 /tmp/prefetch.py \
 && mkdir -p /tmp/spark-checkpoints \
 && chown -R spark:spark /tmp/spark-checkpoints

USER spark
WORKDIR /app
