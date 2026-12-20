import pytest

from jobs import stream_downstream, stream_reviews


class CachedFrame:
    def __init__(self, fail_on_count=False, count_value=0):
        self.fail_on_count = fail_on_count
        self.count_value = count_value
        self.unpersisted = False

    def localCheckpoint(self, eager=False):
        assert eager
        return self

    def persist(self):
        return self

    def count(self):
        if self.fail_on_count:
            raise RuntimeError("batch failed")
        return self.count_value

    def unpersist(self, blocking=False):
        self.unpersisted = True
        return self


class FakeSpark:
    def table(self, _name):
        return object()


@pytest.mark.parametrize("fail_on_count", [False, True])
def test_downstream_releases_cached_review_frames(monkeypatch, fail_on_count):
    annotated = CachedFrame()
    valid = CachedFrame(fail_on_count)
    quarantine = CachedFrame()
    monkeypatch.setattr(stream_downstream, "run_sql_file", lambda *_args: None)
    monkeypatch.setattr(stream_downstream, "ModelHolder", lambda *_args, **_kwargs: object())
    monkeypatch.setattr(stream_downstream, "standardise_shop_cdc", lambda _bronze: object())
    monkeypatch.setattr(stream_downstream, "annotate_reviews", lambda *_args: annotated)
    monkeypatch.setattr(stream_downstream, "split_reviews", lambda _frame: (valid, quarantine))

    reviews = stream_downstream.make_downstream(FakeSpark())["reviews"]
    if fail_on_count:
        with pytest.raises(RuntimeError, match="batch failed"):
            reviews(object(), 1)
    else:
        assert reviews(object(), 1)["n_predictions"] == 0

    assert annotated.unpersisted
    assert valid.unpersisted
    assert quarantine.unpersisted


def test_downstream_releases_bronze_batch_on_failure(monkeypatch):
    bronze = CachedFrame(count_value=1)
    monkeypatch.setattr(stream_reviews, "record_metrics", lambda *_args: None)

    def fail(_bronze, _batch_id):
        raise RuntimeError("batch failed")

    process = stream_reviews.make_downstream_fn("reviews", fail)
    with pytest.raises(RuntimeError, match="batch failed"):
        process(bronze, 1)

    assert bronze.unpersisted
