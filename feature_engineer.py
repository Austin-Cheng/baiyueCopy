import json
from pandas import DataFrame
import pandas as pd

from sklearn.feature_selection import VarianceThreshold
import os

import config


class FeatureEngineer(object):
    def __init__(self, data: DataFrame, node_id, y_col='energy'):
        self.data = data
        self.node_id = node_id
        self.y_col = y_col

        self.categorical_features = json.load(open(os.path.join(config.config_path, 'categorical_features.json')))

        self.variance_threshold = 0.1

    def select_features_by_variance(self):
        var_thresh = VarianceThreshold(threshold=self.variance_threshold)
        transformed_data = var_thresh.fit_transform(
            self.data[[col for col in self.data.columns if col not in self.categorical_features]]
        )
        feature_mask = var_thresh.get_support()
        cols_to_delete = [col for col, flag in zip(self.data.columns, feature_mask) if not flag]

        json.dump(cols_to_delete, open(os.path.join(config.model_path, f'deleted_features_by_variance_{self.node_id}.json'), 'w'))

    def select_features_by_correlation(self):
        data_corr = self.data[[col for col in self.data.columns if col not in self.categorical_features]].corr()
        cols_to_delete = list(data_corr[abs(data_corr.energy) <= 0.1][self.y_col].index.values)

        json.dump(cols_to_delete, open(os.path.join(config.model_path, f'deleted_features_by_correlation_{self.node_id}.json'), 'w'))

    def select(self):
        print(' feature select '.center(100, '-'))
        self.select_features_by_variance()
        self.select_features_by_correlation()


class FeatureProcessor(object):
    def __init__(self, node_id):
        self.node_id = node_id

    def delete_features(self, data: DataFrame):
        # print('\nshape before delete:', data.shape)
        files = [
            os.path.join(config.config_path, 'deleted_features_by_hand.json'),
            os.path.join(config.model_path, f'deleted_features_by_variance_{self.node_id}.json'),
            os.path.join(config.model_path, f'deleted_features_by_correlation_{self.node_id}.json'),
        ]
        cols_to_delete = set()
        for file in files:
            cols_to_delete = cols_to_delete.union(json.load(open(file, 'r')))

        # print('\ndelete features:', len(cols_to_delete))

        data.columns = [col.lower() for col in data.columns]
        data.drop(columns=cols_to_delete, inplace=True, axis=1)
        # print('\nshape after delete:', data.shape)

    @staticmethod
    def categorize(data: DataFrame):
        categorical_features = json.load(open(os.path.join(config.config_path, 'categorical_features.json'), 'r'))

        for feature in categorical_features:
            if feature in data.columns:
                data[feature] = data[feature].astype('category')

    def process(self, data: DataFrame):
        print(' feature process '.center(100, '-'))
        self.delete_features(data)
        self.categorize(data)


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='feature engineer')
    parser.add_argument('--vt', type=float, default=0.1)
    args = parser.parse_args()

    data_train = pd.read_csv(
        os.path.join(config.data_path, 'ADS_split_train.csv'),
        index_col=0,
        parse_dates=[0],
    )

    engineer = FeatureEngineer(data_train, args.vt)
    engineer.select()

