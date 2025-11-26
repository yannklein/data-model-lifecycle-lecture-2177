from taxifare.interface.main import evaluate, preprocess, train
from prefect import task, flow

@task
def preprocess_new_data(min_date: str, max_date: str):
    preprocess(min_date=min_date, max_date=max_date)

@task
def evaluate_production_model(min_date: str, max_date: str):
    eval_mae = evaluate(min_date=min_date, max_date=max_date)
    return eval_mae

@task
def re_train(min_date: str, max_date: str):
    train_mae = train(min_date=min_date, max_date=max_date, split_ratio=0.2)
    return train_mae

@flow
def train_flow():
    min_date = "2015-01-01"
    max_date = "2015-02-01"

    pre_processed = preprocess_new_data.submit(min_date, max_date, return_state=True)
    old_mae = evaluate_production_model.submit(min_date, max_date, wait_for=[pre_processed])
    new_mae = re_train.submit(min_date, max_date, wait_for=[pre_processed])

if __name__ == "__main__":
    train_flow()