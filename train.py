import pickle
import json

import pandas as pd

import lightgbm as lgb

from sklearn.metrics import mean_squared_error, make_scorer
from sklearn.model_selection import GridSearchCV

import os

from feature_engineer import FeatureProcessor
import config
from read_data import DataIO
from config import current_date, model_path
from feature_engineer import FeatureEngineer
from evaluate import Evaluate


class LightLGBTrain:
    def __init__(self, x_train, y_train, node_id, typ):
        self.x_train, self.y_train = x_train, y_train
        self.y_pred = None
        self.node_id = node_id
        self.typ = typ

    def search_best_param(self):
        print(' searching best parameters '.center(100, '-'))

        model = lgb.LGBMRegressor()
        scorer = make_scorer(mean_squared_error, greater_is_better=False)

        param_grids = json.load(open(os.path.join(config.config_path, 'param_grids.json'), 'r'))

        grid_search = GridSearchCV(
            model,
            param_grids,
            scoring=scorer,
            cv=5,
            n_jobs=-1,
            verbose=1
        )

        grid_search.fit(self.x_train, self.y_train)

        best_params = grid_search.best_params_
        # best_score = grid_search.best_score_

        json.dump(best_params, open(os.path.join(config.model_path, f'best_params_{self.node_id}.json'), 'w'))

    def train(self):
        print(' model training '.center(100, '-'))

        if f'best_params_{self.node_id}.json' in os.listdir(model_path):
            best_params = json.load(open(os.path.join(config.model_path, f'best_params_{self.node_id}.json'), 'r'))
        else:
            best_params = json.load(open(os.path.join(config.model_path, 'best_params.json'), 'r'))

        model = lgb.LGBMRegressor(**best_params)
        model.fit(self.x_train, self.y_train)

        pickle.dump(model, open(os.path.join(config.model_path, f'lgb_model_{self.typ}_{self.node_id}.pkl'), 'wb'))


class MultiNodesTrain:
    def __init__(self):
        cfg = json.load(open(os.path.join(config.config_path, 'config.json'), 'r'))
        self.n_test = cfg['min_test_data_length']

        if self.n_test == 0:
            raise Exception('min_test_data_length must bigger than 0')

        self.model_dict = {
            'ceForcastingV1': LightLGBTrain
        }
        self.data_io = DataIO()

    def train_a_node(self, node_id, model_name, first_train_date, y_col, search, end_date=None):
        print(' train a node '.center(100, '-'))

        model = self.model_dict[model_name]
        end_date = end_date if end_date else current_date
        data = self.data_io.read_train_data(node_id, first_train_date.replace('-', ''), end_date.replace('-', ''))

        data_train = data[self.n_test:]
        data_test = data[:self.n_test]

        print('data shape:', data.shape, 'data train shape:', data_train.shape, 'data test shape:', data_test.shape)

        # feature engineering
        FeatureEngineer(data_train, node_id).select()

        # train and test
        x_train = data_train[[col for col in data.columns if col != y_col]]
        y_train = data_train[y_col]

        FeatureProcessor(node_id).process(x_train)

        trainer = model(x_train, y_train, node_id, 'test')
        if search:
            trainer.search_best_param()
        trainer.train()

        # test
        x_test = data_test[[col for col in data.columns if col != y_col]]
        y_test = data_test[[y_col]]

        FeatureProcessor(node_id).process(x_test)

        evaluator = Evaluate(x_test, y_test, node_id, 'test')
        evaluator.evaluate()
        evaluator.feature_importance()
        evaluator.save_report()

        # final train
        x_train = data[[col for col in data.columns if col != y_col]]
        y_train = data[y_col]

        FeatureProcessor(node_id).process(x_train)

        trainer = model(x_train, y_train, node_id, 'final')
        trainer.train()

        json.dump(list(x_train.columns), open(os.path.join(config.model_path, f'columns_{node_id}.json'), 'w'))

    def train_multi_nodes(self, df: pd.DataFrame, y_col='energy', search=False):
        print(' train multi nodes '.center(100, '-'))

        for record in df.to_dict(orient='records'):
            node_id = record['node_id']
            model_name = record['forecast_model_name']
            first_train_date = record['first_train_date']
            self.train_a_node(node_id, model_name, first_train_date, y_col, search)


if __name__ == '__main__':
    import argparse

    print(' read arguments '.center(100, '-'))

    parser = argparse.ArgumentParser(description='train a node')
    parser.add_argument('--node_id', type=str)
    parser.add_argument('--model_name', type=str)
    parser.add_argument('--st', type=str)
    parser.add_argument('--et', type=str)
    args = parser.parse_args()

    print('node_id:', args.node_id, 'model name:', args.model_name, 'start date:', args.st, 'end date:', args.et)
    MultiNodesTrain().train_a_node(args.node_id, args.model_name, args.st, 'energy', False, args.et)
