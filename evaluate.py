
import pickle
import json

from sklearn.metrics import mean_absolute_error, mean_absolute_percentage_error

import pandas as pd

from feature_engineer import FeatureProcessor

import warnings, os

import config


warnings.filterwarnings('ignore')


class Evaluate:
    def __init__(self, x_test, y_test, node_id, typ, model=None):
        self.node_id = node_id
        self.typ = typ
        if model:
            self.model = model
        else:
            self.model = pickle.load(open(os.path.join(config.model_path, f'lgb_model_{self.typ}_{self.node_id}.pkl'), 'rb'))

        self.x_test = x_test
        self.y_test = y_test

        self.y_pred = self.model.predict(self.x_test)
        self.y_pred = pd.Series(self.y_pred, index=x_test.index)

    def save_report(self):
        ys = pd.concat([self.y_test, self.y_pred], axis=1)
        ys.to_csv(os.path.join(config.model_path, 'report.csv'))

    def evaluate(self):
        print('\nEvaluating model...')

        mae = mean_absolute_error(self.y_test, self.y_pred)
        print('\nmae:{}'.format(mae))

        mape = mean_absolute_percentage_error(self.y_test, self.y_pred)
        print('\nmape:{}'.format(mape))

    def feature_importance(self):
        print('\ngenerating feature importance...')
        feature_importance = self.model.booster_.feature_importance(importance_type='gain')
        feature_names = self.model.booster_.feature_name()

        feature_importance_dict = dict(zip(feature_names, feature_importance))

        feature_importance_list = sorted(feature_importance_dict.items(), key=lambda item: item[1], reverse=True)

        json.dump(feature_importance_list, open(os.path.join(config.model_path, f'feature_importance_{self.node_id}.json'), 'w'))


if __name__ == '__main__':
    data = pd.read_csv(
        os.path.join(config.data_path, 'ADS_split_test.csv'),
        index_col=0,
        parse_dates=[0]
    )

    print('\ntesting data shape:', data.shape)

    x_test = data[[col for col in data.columns if col != 'energy']]
    y_test = data[['energy']]

    processor = FeatureProcessor()
    processor.process(x_test)

    evaluator = Evaluate(x_test, y_test)
    evaluator.evaluate()
    evaluator.feature_importance()
    evaluator.save_report()
