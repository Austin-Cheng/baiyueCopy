import json
import pickle

import pandas as pd
import numpy as np


from typing import List, Dict
from feature_engineer import FeatureProcessor
import os
import config
from read_data import DataIO
from datetime import datetime, timedelta
import pytz


class Predict:
    def __init__(self, node_id, model_file, predict_start_time, future=24):
        self.predict_start_time = predict_start_time
        print(os.path.join(config.model_path, model_file))
        with open(os.path.join(config.model_path, model_file), 'rb') as f:
            self.model = pickle.load(f)

        self.future = future
        self.node_id = node_id

    def predict_1h(self, x):
        y_pred = self.model.predict(x)
        return y_pred

    @staticmethod
    def energy_lag_features(lags: Dict, cat='energy'):
        lags = lags['energy']
        lag_features = {}

        # last n hour
        for i in [1, 2, 3, 4, 5, 6]:
            lag_features[f'last_{i}h_{cat}'] = lags[i - 1]

        # last n hours mean/max/min/fluctuation
        for i in [2, 3, 4, 6, 9, 12, 15, 18, 21, 24]:
            lag_features[f'last_{i}h_mean_{cat}'] = np.mean(lags[:i])
            lag_features[f'last_{i}h_max_{cat}'] = max(lags[:i])
            lag_features[f'last_{i}h_min_{cat}'] = min(lags[:i])
            lag_features[f'last_{i}h_fluctuation_{cat}'] = lag_features[f'last_{i}h_max_{cat}'] - lag_features[f'last_{i}h_min_{cat}']

        lag_features[f'1h_vs_24h_{cat}'] = lag_features[f'last_1h_{cat}'] - lag_features[f'last_24h_mean_{cat}']
        lag_features[f'1h_vs_2h_{cat}'] = lag_features[f'last_1h_{cat}'] - lag_features[f'last_2h_{cat}']

        return lag_features

    @staticmethod
    def meteorology_lag_features(lags: List, cat: str):
        lag_features = {}

        # last n hour
        for i in [1]:
            lag_features[f'last_{i}h_{cat}'] = lags[i - 1]

        # last n hours mean/max/min/fluctuation
        for i in [2, 3, 6, 12, 24]:
            lag_features[f'last_{i}h_mean_{cat}'] = np.mean(lags[:i])
            lag_features[f'last_{i}h_max_{cat}'] = max(lags[:i])
            lag_features[f'last_{i}h_min_{cat}'] = min(lags[:i])

        for i in [6, 12, 24]:
            lag_features[f'last_{i}h_fluctuation_{cat}'] = lag_features[f'last_{i}h_max_{cat}'] - lag_features[f'last_{i}h_min_{cat}']

        lag_features[f'1h_vs_24h_{cat}'] = lag_features[f'last_1h_{cat}'] - lag_features[f'last_24h_mean_{cat}']

        return lag_features

    def predict_24h(self, mete_forecast: List, mete_history: Dict, dt: Dict, energy_history: Dict):

        ys = []
        for i in range(self.future):
            features = {}
            features.update(self.energy_lag_features(energy_history))
            for k in mete_history.keys():
                features.update(self.meteorology_lag_features(mete_history[k], k))
            features.update(mete_forecast[i])
            features.update(dt[i])
            features = pd.DataFrame(features, index=[0])

            FeatureProcessor(self.node_id).process(features)

            features = features[json.load(open(os.path.join(config.model_path, f'columns_{self.node_id}.json'), 'r'))]
            y = self.model.predict(features, verbose=-1)[0]
            ys.append(y)

            energy_history['energy'] = [y] + energy_history['energy'][:-1]
            for k in mete_history.keys():
                mete_history[k] = [mete_forecast[i][k]] + mete_history[k][:-1]
        return ys


class MultiNodesPredict:
    def __init__(self, predict_start_time):
        self.predict_start_time = predict_start_time
        self.tm = pd.date_range(start=self.predict_start_time, end=self.predict_start_time + timedelta(hours=24), freq='H', inclusive='left')
        beijing_tz = pytz.timezone('Asia/Shanghai')
        self.ts = [beijing_tz.localize(t).astimezone(beijing_tz).timestamp() for t in self.tm]

        self.model_dict = {
            'ceForcastingV1': 'lgb_model_final_{}.pkl'
        }
        self.dtypes = {
            'node_id': str,
            'node_name': str,
            'type': str,
            'predict_ts': int,
            'predict_tm': str,
            'predict_val': float,
            'nth_hour': int,
            'stat_ts': int,
            'stat_tm': str,
            'day_pt': str,
        }
        self.data_io = DataIO()

    def predict_a_node(self, node_id, node_name, model):
        print(' predict a node '.center(100, '-'))
        df_for_mete, df_his_mete, df_time = self.data_io.read_predict_common_data(self.predict_start_time)
        df_his_enr = self.data_io.read_predict_data(self.predict_start_time, node_id)
        model_file = self.model_dict[model].format(node_id)
        ys = Predict(node_id, model_file, self.predict_start_time, args.future).predict_24h(df_for_mete, df_his_mete, df_time, df_his_enr)

        ys = {
            'node_id': node_id,
            'node_name': node_name,
            'type': 'Electricity',
            'predict_ts': self.ts,
            'predict_tm': [t.strftime('%Y-%m-%d %H:%M:%S') for t in self.tm],
            'predict_val': ys,
            'nth_hour': [i for i in range(24)],
            'stat_ts': self.ts[0],
            'stat_tm': self.predict_start_time.strftime('%Y-%m-%d %H:%M:%S'),
            'day_pt': [t.strftime('%Y%m%d') for t in self.tm],
        }

        ys = pd.DataFrame(ys).astype(self.dtypes)
        df = DataIO().spark.createDataFrame(ys.values.tolist(), list(ys.columns))
        df.write.insertInto("paimon.bigdata_proj.dwm_energy_forecast_history_ts_one_hour")

    def predict_multi_nodes(self):
        print(' predict multi nodes '.center(100, '-'))
        nodes = self.data_io.read_config('predict')
        for rec in nodes.to_dict(orient='records'):
            node_id = rec['node_id']
            node_name = rec['node_name']
            model = rec['forecast_model_name']
            self.predict_a_node(node_id, node_name, model)


if __name__ == '__main__':
    import argparse

    pd.set_option('display.max_columns', None)

    print(' read arguments '.center(100, '-'))

    predict_start_time = datetime.now()
    predict_start_time = predict_start_time - timedelta(minutes=predict_start_time.minute) - timedelta(seconds=predict_start_time.second) - timedelta(microseconds=predict_start_time.microsecond)
    predict_start_time = predict_start_time.strftime('%Y-%m-%d %H:%M:%S')

    parser = argparse.ArgumentParser(description='predict future 24 hours energy')
    parser.add_argument('--future', type=int, default=24)
    parser.add_argument('--st', type=str, default=predict_start_time)
    args = parser.parse_args()

    print('predict start time:', args.st, 'future:', args.future)

    st = datetime.strptime(args.st, "%Y-%m-%d %H:%M:%S")

    MultiNodesPredict(st).predict_multi_nodes()
