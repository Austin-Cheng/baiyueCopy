# from pyspark.sql import SparkSession
# import os
#
#
# os.environ['JAVA_HOME'] = "/opt/java"
#
# # jars_dir = "/root/chengmingfei/baiyue/jars"
# # jar_files = [os.path.join(jars_dir, file) for file in os.listdir(jars_dir)]
# #
# # spark = SparkSession.builder \
# #     .appName("Read PaiMongo Table") \
# #     .config("spark.jars", ",".join(jar_files)) \
# #     .config("spark.sql.catalog.paimon", "org.apache.paimon.spark.SparkCatalog") \
# #     .config("spark.sql.catalog.paimon.metastore", "hive") \
# #     .config("spark.sql.catalog.paimon.uri", "thrift://172.21.234.41:9083") \
# #     .config("spark.sql.catalog.paimon.warehouse", "hdfs:///paimon/bigdata_proj") \
# #     .getOrCreate()
#
# jars_dir = "/root/chengmingfei/baiyue/jars"
# jar_files = [os.path.join(jars_dir, file) for file in os.listdir(jars_dir)]
#
# print(jar_files)
#
# spark = SparkSession.builder \
#     .appName("Read PaiMongo Table") \
#     .config("spark.jars", ",".join(jar_files)) \
#     .config("spark.sql.catalog.paimon", "org.apache.paimon.spark.SparkCatalog") \
#     .config("spark.sql.catalog.paimon.metastore", "hive") \
#     .config("spark.sql.catalog.paimon.uri", "thrift://test-bd02:9083") \
#     .config("spark.sql.catalog.paimon.warehouse", "hdfs:///paimon/bigdata_proj") \
#     .getOrCreate()
#
# sql = """
#         select pre_dimension_tm, dimension_tm, updatetime, humidity, temperature
#         from paimon.bigdata_proj.dwm_env_atmosphere_api_future_24h_ts_day
#         where day_pt = '20240801'
#         and   dimension_tm = '2024-08-01 12:00:00'
#         and   pre_dimension_tm >= '2024-08-01 12:00:00'
#         order by pre_dimension_tm
#         limit 24
# """
# df = spark.sql(sql)
#
#
# print(df.show(10))
# print(type(df))
