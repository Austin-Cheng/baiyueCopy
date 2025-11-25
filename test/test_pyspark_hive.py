# from pyspark.sql import SparkSession
#
#
# spark = SparkSession.builder \
#     .appName("Read Hive Table") \
#     .config("hive.metastore.uris", "thrift://172.21.234.41:9083") \
#     .master("local[*]") \
#     .enableHiveSupport() \
#     .getOrCreate()
#
# sql = """
# select * from nimbus_bigdata.ods_devicemgr_product limit 10
# """
# df = spark.sql(sql)
#
# print(df.show(5))
