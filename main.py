#
# from sqlalchemy import create_engine
#
# import pandas as pd
#
#
# engine = create_engine('hive://root@172.21.234.41:10000/nimbus_bigdata?auth=NONE')
#
# sql = """
# SELECT * FROM nimbus_bigdata.ods_kv_ts_quarter_hour
# where device_id ='0ceaf5fa-4518-40ed-ab43-87f1cdb48131'
# and   day_pt='20240524'
# """
#
# data = pd.read_sql(
#     sql=sql,
#     con=engine
# )
# print(data)
