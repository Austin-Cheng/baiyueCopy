import pandas as pd
from read_data import DataIO
from datetime import datetime


pd.set_option('display.max_rows', 500)


class GenEnergyFeature:
    def __init__(self):
        self.data_io = DataIO()

    def gen_a_node(self, node_id, node_name, st, et):
        il = len(pd.date_range(st, et, freq='H', inclusive='left'))
        df = self.data_io.read_basic_data('energy', node_id, st, et)

        mis_rate = (il - df.shape[0]) / il
        print('min time:,', df.index.min(), 'max time:', df.index.max(), 'length:', df.shape[0], 'ideal length:', il, 'missing rate:', mis_rate)
        if mis_rate > 0.1:
            raise Exception('missing rate is too high')

        merged_df = df.copy(deep=True)
        for h in [1, 2, 3, 4, 5, 6]:
            merged_df = pd.concat(
                [
                    merged_df,
                    df.shift(h, freq='h').rename(columns={'energy': 'last_{}h_energy'.format(h)})
                ],
                axis=1,
                join='outer'
            )
        for size in [2, 3, 4, 6, 9, 12, 15, 18, 21, 24]:
            merged_df = pd.concat(
                [
                    merged_df,
                    merged_df['last_1h_energy'].rolling(window=size).mean().rename('last_{}h_mean_energy'.format(size))
                ],
                axis=1,
                join='outer'
            )
        for size in [2, 3, 4, 6, 9, 12, 15, 18, 21, 24]:
            merged_df = pd.concat(
                [
                    merged_df,
                    merged_df['last_1h_energy'].rolling(window=size).max().rename('last_{}h_max_energy'.format(size))
                ],
                axis=1,
                join='outer'
            )
        for size in [2, 3, 4, 6, 9, 12, 15, 18, 21, 24]:
            merged_df = pd.concat(
                [
                    merged_df,
                    merged_df['last_1h_energy'].rolling(window=size).min().rename('last_{}h_min_energy'.format(size))
                ],
                axis=1,
                join='outer'
            )
        for h in [2, 3, 4, 6, 9, 12, 15, 18, 21, 24]:
            merged_df['last_{}h_fluctuation_energy'.format(h)] = merged_df['last_{}h_max_energy'.format(h)] - merged_df[
                'last_{}h_min_energy'.format(h)]
        merged_df['1h_vs_24h_energy'] = merged_df['last_1h_energy'] - merged_df['last_24h_mean_energy']
        merged_df['1h_vs_2h_energy'] = merged_df['last_1h_energy'] - merged_df['last_2h_energy']
        merged_df = merged_df.dropna(how='any')
        merged_df['node_id'] = node_id
        merged_df['node_name'] = node_name
        merged_df['dimension_tm'] = merged_df.index
        merged_df['day_pt'] = merged_df['dimension_tm'].dt.strftime('%Y%m%d')
        for col in merged_df.columns:
            if col in ['node_id', 'node_name', 'dimension_tm', 'day_pt']:
                merged_df[col] = merged_df[col].astype(str)
            else:
                merged_df[col] = merged_df[col].astype(float)

        mis_rate = (il - 24 - df.shape[0])/(il - 24)
        print('energy feature', 'min time:,', merged_df.dimension_tm.min(), 'max time:', merged_df.dimension_tm.max(), 'length:', merged_df.shape[0], 'ideal length:', il - 24, 'missing rate:', mis_rate)
        if mis_rate > 0.1:
            raise Exception('missing rate is too high')

        cols = ['node_id', 'node_name', 'dimension_tm', 'energy', 'last_1h_energy', 'last_2h_energy', 'last_3h_energy', 'last_4h_energy', 'last_5h_energy', 'last_6h_energy', 'last_2h_mean_energy', 'last_3h_mean_energy', 'last_4h_mean_energy', 'last_6h_mean_energy', 'last_9h_mean_energy', 'last_12h_mean_energy', 'last_15h_mean_energy', 'last_18h_mean_energy', 'last_21h_mean_energy', 'last_24h_mean_energy', 'last_2h_max_energy', 'last_3h_max_energy', 'last_4h_max_energy', 'last_6h_max_energy', 'last_9h_max_energy', 'last_12h_max_energy', 'last_15h_max_energy', 'last_18h_max_energy', 'last_21h_max_energy', 'last_24h_max_energy', 'last_2h_min_energy', 'last_3h_min_energy', 'last_4h_min_energy', 'last_6h_min_energy', 'last_9h_min_energy', 'last_12h_min_energy', 'last_15h_min_energy', 'last_18h_min_energy', 'last_21h_min_energy', 'last_24h_min_energy', 'last_2h_fluctuation_energy', 'last_3h_fluctuation_energy', 'last_4h_fluctuation_energy', 'last_6h_fluctuation_energy', 'last_9h_fluctuation_energy', 'last_12h_fluctuation_energy', 'last_15h_fluctuation_energy', 'last_18h_fluctuation_energy', 'last_21h_fluctuation_energy', 'last_24h_fluctuation_energy', '1h_vs_24h_energy', '1h_vs_2h_energy', 'day_pt']
        merged_df = merged_df[cols]
        if merged_df.shape[0] > 0:
            merged_df = self.data_io.spark.createDataFrame(merged_df.values.tolist(), list(merged_df.columns))
            merged_df.write.insertInto("paimon.bigdata_proj.dwm_energy_energy_prediction_electricity_identity_ts_one_hour")

    def gen(self):
        print(' generate energy feature '.center(100, '-'))
        df = self.data_io.read_config('first')
        for row in df.to_dict('records'):
            node_id = row['node_id']
            node_name = row['node_name']
            st = row['first_train_date'] + ' 00:00:00'
            et = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            print('node id:', node_id, 'node name:', node_name, 'start time:', st, 'end time:', et)
            self.gen_a_node(node_id, node_name, st, et)


if __name__ == '__main__':
    import argparse

    generator = GenEnergyFeature()

    parser = argparse.ArgumentParser(description='generate energy feature')
    parser.add_argument('--st', type=str, default=None)
    parser.add_argument('--et', type=str, default=None)
    parser.add_argument('--node_id', type=str, default=None)
    parser.add_argument('--node_name', type=str, default=None)

    args = parser.parse_args()

    if args.st is not None and args.et is not None and args.node is not None:
        generator.gen_a_node(args.node_id, args.node_name, args.st, args.et)
    else:
        generator.gen()
