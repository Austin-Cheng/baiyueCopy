from pyspark.sql import SparkSession

import pandas as pd

import os
from datetime import timedelta, date, datetime
import warnings
import json

from dt import gen_datetime_features
import config
from config import current_date, current_time


warnings.filterwarnings('ignore')
pd.set_option('display.max_columns', 20)


class DataIO:
    def __init__(self):

        cfg = json.load(open(os.path.join(config.config_path, 'config.json'), 'r'))

        self.spark = SparkSession.builder \
            .appName("Read PaiMongo Table") \
            .config("spark.jars", ",".join(config.jar_files)) \
            .config("spark.sql.catalog.paimon", "org.apache.paimon.spark.SparkCatalog") \
            .config("spark.sql.catalog.paimon.metastore", "hive") \
            .config("spark.sql.catalog.paimon.uri", cfg['uri']) \
            .config("spark.sql.catalog.paimon.warehouse", cfg['warehouse']) \
            .getOrCreate()

        self.min_train_data_length = cfg['min_train_data_length']

    def read_config(self, typ):
        print(' reading config '.center(100, '-'))
        df = None
        if typ == 'first':

            sql = """
                    select *
                    from paimon.bigdata_proj.ods_energy_energy_node_forecast_model
                    where status = True
                    and   model_status = 1
                    and   DATE_ADD(first_train_date, min_train_days) < '{current_date}'
                    and   (first_train_time is NULL or first_train_time < update_time)
            """.format(current_date=current_date)
            df = self.spark.sql(sql)
            df = df.toPandas()
        if typ == 'scheduled':
            sql = """
                    select node_id, forecast_model_name, first_train_date
                    from paimon.bigdata_proj.ods_energy_energy_node_forecast_model
                    where status = True
                    and   model_status = 1
                    and   DATE_ADD(first_train_date, min_train_days) < '{current_date}'
                    and   first_train_time > update_time
                    and   DATEDIFF('{current_time}', first_train_time) > 3
            """.format(current_date=current_date, current_time=current_time)
            df = self.spark.sql(sql)
            df = df.toPandas()
        if typ == 'predict':
            sql = """
                    select node_id, node_name, forecast_model_name
                    from paimon.bigdata_proj.ods_energy_energy_node_forecast_model
                    where status = True
                    and   model_status = 1
                    and   first_train_time is not NULL
            """
            df = self.spark.sql(sql)
            df = df.toPandas()
        print(sql)
        print(df)
        return df

    def read_basic_data(self, typ, node_id, st=None, et=None):
        print(' read basic data '.center(100, '-'))
        if st and et:
            st_date = datetime.strptime(st, '%Y-%m-%d %H:%M:%S')
            st_date_str = st_date.strftime('%Y%m%d')
            et_future_1d_date = datetime.strptime(et, '%Y-%m-%d  %H:%M:%S') + timedelta(days=1)
            et_future_1d_date_str = et_future_1d_date.strftime('%Y%m%d')
            sql = """
                    select dimension_tm, attr_key, attr_val
                    from paimon.bigdata_proj.dwm_energy_energy_prediction_data_base_ts_one_hour
                    where node_id = '{node_id}'
                    and   day_pt >= '{dp1}'
                    and   day_pt <= '{dp2}'
                    and   dimension_tm >= '{st}'
                    and   dimension_tm <= '{et}'
            """.format(node_id=node_id, st=st, et=et, dp1=st_date_str, dp2=et_future_1d_date_str)
        else:
            sql = """
                    select dimension_tm, attr_key, attr_val
                    from paimon.bigdata_proj.dwm_energy_energy_prediction_data_base_ts_one_hour
                    where node_id = '{node_id}'
            """.format(node_id=node_id)
        print(sql)
        df = self.spark.sql(sql)
        df = df.toPandas()
        if typ == 'energy':
            df.drop('attr_key', axis=1, inplace=True)
            df.rename(columns={'attr_val': 'energy'}, inplace=True)
        df.set_index('dimension_tm', inplace=True)
        df.index = pd.to_datetime(df.index)
        df.sort_index(ascending=False, inplace=True)
        return df

    def read_train_data(self, node_id, start_date, end_date):
        print(' reading energy features '.center(100, '-'))

        sql1 = """
        select *
        from paimon.bigdata_proj.dwm_energy_energy_prediction_electricity_identity_ts_one_hour
        where node_id = '{node_id}'
        and   day_pt >= '{st}'
        and   day_pt <= '{et}'
        order by dimension_tm desc
        """.format(node_id=node_id, st=start_date, et=end_date)
        df1 = self.spark.sql(sql1)
        df1 = df1.toPandas()
        cols = json.load(open(os.path.join(config.config_path, 'energy_feature.json'), 'r'))
        df1 = df1[cols]
        df1 = df1.set_index('dimension_tm')
        df1.index = pd.to_datetime(df1.index)

        print(sql1)
        print('shape(49/48):', df1.shape, 'min time:', df1.index.min(), 'max time:', df1.index.max())
        if df1.shape[0] < self.min_train_data_length:
            raise Exception('energy data is not enough')
        print(' reading meteorology features '.center(100, '-'))

        sql2 = """
        select *
        from paimon.bigdata_proj.dwm_energy_energy_prediction_atmosphere_identity_ts_one_hour
        where   day_pt >= '{st}'
        and     day_pt <= '{et}'
        order by dimension_tm desc
        """.format(st=start_date, et=end_date)
        df2 = self.spark.sql(sql2)
        df2 = df2.toPandas()
        cols = json.load(open(os.path.join(config.config_path, 'meteorology_feature.json'), 'r'))
        df2 = df2[cols]
        df2 = df2.set_index('dimension_tm')
        df2.index = pd.to_datetime(df2.index)

        print(sql2)
        print('shape(42):', df2.shape, 'min time:', df1.index.min(), 'max time:', df2.index.max())
        if df2.shape[0] < self.min_train_data_length:
            raise Exception('meteorology data is not enough')
        print(' generating time features '.center(100, '-'))

        df3 = gen_datetime_features(start_date + ' 00:00:00', end_date + ' 23:00:00')
        print('shape(16):', df3.shape, 'min time:', df3.index.min(), 'max time:', df3.index.max())

        print(' join training data '.center(100, '-'))

        df = pd.concat([df1, df2, df3], axis=1, join='inner')
        df.sort_index(ascending=False, inplace=True)

        print('shape(107/106):', df.shape, 'min time:', df.index.min(), 'max time:', df.index.max())
        if df.shape[0] < self.min_train_data_length:
            raise Exception('training data is not enough')

        return df

    def read_predict_common_data(self, predict_time):
        print(' read predict common data '.center(100, '-'))

        predict_date_str = predict_time.strftime('%Y%m%d')
        predict_time_str = predict_time.strftime('%Y-%m-%d %H:%M:%S')

        last_1d_time = predict_time - timedelta(days=1)
        last_1d_time_str = last_1d_time.strftime('%Y-%m-%d %H:%M:%S')
        last_1d_date_str = last_1d_time.strftime('%Y%m%d')

        future_1d_time = predict_time + timedelta(days=1)

        print(' read 24 hours forecasting meteorology data '.center(100, '-'))

        sql = """
            select pre_dimension_tm, dimension_tm, updatetime, humidity, temperature
            from paimon.bigdata_proj.dwm_env_atmosphere_api_future_24h_ts_one_hour
            where day_pt = '{day_pt}'
            and   dimension_tm = '{dimension_tm}'
            and   pre_dimension_tm >= '{dimension_tm}'
            order by pre_dimension_tm
            limit 24
        """.format(day_pt=predict_date_str, dimension_tm=predict_time_str)
        print(sql)
        df_for_mete = self.spark.sql(sql)
        df_for_mete = df_for_mete.toPandas()
        df_for_mete.drop('dimension_tm', axis=1, inplace=True)
        df_for_mete.drop('pre_dimension_tm', axis=1, inplace=True)
        df_for_mete.drop('updatetime', axis=1, inplace=True)

        if df_for_mete.shape[0] != 24 or df_for_mete.isnull().values.any():
            raise ValueError('forecasting meteorology error, size:', df_for_mete.shape[0], 'nan: ', df_for_mete.isnull().values.any())

        df_for_mete = df_for_mete.to_dict(orient='records')

        print(' read 24 hours history meteorology data '.center(100, '-'))

        sql = """
            select dimension_tm, attr_key, attr_val
            from paimon.bigdata_proj.dwm_energy_energy_prediction_data_base_ts_one_hour
            where day_pt in ('{predict_date_str}', '{last_1d_date_str}')
            and   attr_key in ('humidity', 'temperature')
            and   dimension_tm < '{predict_time_str}'
            and   dimension_tm >= '{last_1d_time_str}'
            order by dimension_tm desc
        """.format(predict_date_str=predict_date_str, last_1d_date_str=last_1d_date_str, predict_time_str=predict_time_str, last_1d_time_str=last_1d_time_str)
        print(sql)
        df_his_mete = self.spark.sql(sql)
        df_his_mete = df_his_mete.toPandas()
        df_his_mete = df_his_mete.pivot_table(values='attr_val', index='dimension_tm', columns='attr_key').sort_index(ascending=False)
        # df_his_mete.drop('dimension_tm', axis=1, inplace=True)

        if df_his_mete.shape[0] != 24 or df_his_mete.isnull().values.any():
            raise ValueError('history meteorology error, size:', df_his_mete.shape[0], 'nan: ', df_his_mete.isnull().values.any())

        df_his_mete = df_his_mete.to_dict(orient='list')

        df_time = gen_datetime_features(predict_time_str, future_1d_time)
        df_time = df_time.to_dict(orient='records')

        return df_for_mete, df_his_mete, df_time

    def read_predict_data(self, predict_time, node_id):
        print(' read predict data '.center(100, '-'))
        predict_date_str = predict_time.strftime('%Y%m%d')
        predict_time_str = predict_time.strftime('%Y-%m-%d %H:%M:%S')

        last_1d_time = predict_time - timedelta(days=1)
        last_1d_time_str = last_1d_time.strftime('%Y-%m-%d %H:%M:%S')
        last_1d_date_str = last_1d_time.strftime('%Y%m%d')

        print(' read 24 hours history energy data '.center(100, '-'))

        sql = """
        select dimension_tm, attr_val as energy
        from paimon.bigdata_proj.dwm_energy_energy_prediction_data_base_ts_one_hour
        where day_pt in ('{predict_date_str}', '{last_1d_date_str}')
        and   node_id = '{node_id}'
        and   dimension_tm < '{predict_time_str}'
        and   dimension_tm >= '{last_1d_time_str}'
        order by dimension_tm desc
        """.format(predict_date_str=predict_date_str, last_1d_date_str=last_1d_date_str, predict_time_str=predict_time_str, last_1d_time_str=last_1d_time_str, node_id=node_id)
        print(sql)
        df_his_enr = self.spark.sql(sql)
        df_his_enr = df_his_enr.toPandas()
        df_his_enr.drop('dimension_tm', axis=1, inplace=True)

        if df_his_enr.shape[0] != 24 or df_his_enr.isnull().values.any():
            raise ValueError('history energy error, size:', df_his_enr.shape[0], 'nan: ', df_his_enr.isnull().values.any())

        df_his_enr = df_his_enr.to_dict(orient='list')

        return df_his_enr


if __name__ == '__main__':
    import argparse

    today = date.today().strftime('%Y%m%d')

    parser = argparse.ArgumentParser(description='read data')
    parser.add_argument('--st', type=str, default='20240411')
    parser.add_argument('--et', type=str, default=today)
    parser.add_argument('--tn', type=int, default=72)
    args = parser.parse_args()

    data_io = DataIO()
    data = data_io.read_train_data(args.st, args.et)

    data[:-args.tn].to_csv(os.path.join(config.data_path, 'ADS_train.csv'))
    data.sort_index(ascending=False, inplace=True)
    data[args.tn:].to_csv(os.path.join(config.data_path, 'ADS_split_train.csv'))
    data[:args.tn].to_csv(os.path.join(config.data_path, 'ADS_split_test.csv'))
