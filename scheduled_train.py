from read_data import DataIO
from train import MultiNodesTrain


def scheduled_train():
    data_io = DataIO()
    nodes = data_io.read_config('scheduled')
    MultiNodesTrain().train_multi_nodes(nodes)


if __name__ == '__main__':
    scheduled_train()
