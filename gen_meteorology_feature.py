import pandas as pd
from read_data import DataIO


pd.set_option('display.max_rows', 500)


class GenMeteorologyFeature:
    def __init__(self):
        self.data_io = DataIO()

    def gen(self, st=None, et=None):
        print(' generate meteorology feature '.center(100, '-'))
        if st and et:
            df_ = self.data_io.read_basic_data('atmosphere', 'atmosphere', st, et)
        else:
            df_ = self.data_io.read_basic_data('atmosphere', 'atmosphere')

        dfs = []
        for atmos in df_['attr_key'].unique():
            df = df_[df_['attr_key'] == atmos][['attr_val']].rename(columns={'attr_val': atmos})

            merged_df = df.copy(deep=True)

            for h in [1]:
                merged_df = pd.concat(
                    [
                        merged_df,
                        df.shift(h, freq='h').rename(columns={atmos: f'last_{h}h_{atmos}'})
                    ],
                    axis=1,
                    join='outer'
                )
            for size in [2, 3, 6, 12, 24]:
                merged_df = pd.concat(
                    [
                        merged_df,
                        merged_df['last_1h_{}'.format(atmos)].rolling(window=size).mean().rename('last_{}h_mean_{}'.format(size, atmos))
                    ],
                    axis=1,
                    join='outer'
                )
            for size in [2, 3, 6, 12, 24]:
                merged_df = pd.concat(
                    [
                        merged_df,
                        merged_df['last_1h_{}'.format(atmos)].rolling(window=size).max().rename('last_{}h_max_{}'.format(size, atmos))
                    ],
                    axis=1,
                    join='outer'
                )
            for size in [2, 3, 6, 12, 24]:
                merged_df = pd.concat(
                    [
                        merged_df,
                        merged_df['last_1h_{}'.format(atmos)].rolling(window=size).min().rename('last_{}h_min_{}'.format(size, atmos))
                    ],
                    axis=1,
                    join='outer'
                )
            for h in [6, 12, 24]:
                merged_df['last_{}h_fluctuation_{}'.format(h, atmos)] = merged_df['last_{}h_max_{}'.format(h, atmos)] - merged_df[
                    'last_{}h_min_{}'.format(h, atmos)]
            merged_df['1h_vs_24h_{}'.format(atmos)] = merged_df['last_1h_{}'.format(atmos)] - merged_df['last_24h_mean_{}'.format(atmos)]
            merged_df = merged_df.dropna(how='any')
            dfs.append(merged_df)

        dfs = pd.concat(dfs, axis=1)
        dfs['dimension_tm'] = dfs.index
        dfs['day_pt'] = dfs['dimension_tm'].dt.strftime('%Y%m%d')
        for col in dfs.columns:
            if col in ['dimension_tm', 'day_pt']:
                dfs[col] = dfs[col].astype(str)
            else:
                dfs[col] = dfs[col].astype(float)
        cols = ['dimension_tm', 'humidity', 'last_1h_humidity', 'last_2h_mean_humidity', 'last_3h_mean_humidity', 'last_6h_mean_humidity','last_12h_mean_humidity', 'last_24h_mean_humidity','last_2h_max_humidity', 'last_3h_max_humidity', 'last_6h_max_humidity','last_12h_max_humidity', 'last_24h_max_humidity','last_2h_min_humidity', 'last_3h_min_humidity', 'last_6h_min_humidity','last_12h_min_humidity', 'last_24h_min_humidity','last_6h_fluctuation_humidity', 'last_12h_fluctuation_humidity','last_24h_fluctuation_humidity', '1h_vs_24h_humidity', 'temperature','last_1h_temperature', 'last_2h_mean_temperature','last_3h_mean_temperature', 'last_6h_mean_temperature','last_12h_mean_temperature', 'last_24h_mean_temperature','last_2h_max_temperature', 'last_3h_max_temperature','last_6h_max_temperature', 'last_12h_max_temperature','last_24h_max_temperature', 'last_2h_min_temperature','last_3h_min_temperature', 'last_6h_min_temperature','last_12h_min_temperature', 'last_24h_min_temperature','last_6h_fluctuation_temperature', 'last_12h_fluctuation_temperature','last_24h_fluctuation_temperature', '1h_vs_24h_temperature', 'day_pt']
        dfs = dfs[cols]
        dfs = self.data_io.spark.createDataFrame(dfs.values.tolist(), list(dfs.columns))
        dfs.write.insertInto("paimon.bigdata_proj.dwm_energy_energy_prediction_atmosphere_identity_ts_one_hour")


if __name__ == '__main__':
    import argparse

    generator = GenMeteorologyFeature()

    parser = argparse.ArgumentParser(description='generate meteorology feature')
    parser.add_argument('--st', type=str, default=None)
    parser.add_argument('--et', type=str, default=None)

    args = parser.parse_args()

    if args.st is not None and args.et is not None and args.node is not None:
        print('arguments:', args.st, args.et, args.node)
        generator.gen(args.st, args.et)
    else:
        generator.gen()
