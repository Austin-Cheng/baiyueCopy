from read_data import DataIO
from train import MultiNodesTrain
from config import current_time


def first_train():
    data_io = DataIO()
    nodes = data_io.read_config('first')
    if nodes.shape[0] != 0:
        MultiNodesTrain().train_multi_nodes(nodes)
        nodes['first_train_time'] = current_time

        nodes = data_io.spark.createDataFrame(nodes.values.tolist(), list(nodes.columns))
        nodes.write.insertInto("paimon.bigdata_proj.ods_energy_energy_node_forecast_model")


if __name__ == '__main__':
    first_train()
