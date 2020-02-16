import pytest

from rivulet.records import Record


def test_defaults():
    record = Record({"page": "/"}, 1000)
    assert record.key is None
    assert record.partition == 0
    assert record.offset == -1


def test_with_value_and_key_copy():
    record = Record(1, 1000, partition=2, offset=7)
    keyed = record.with_key("a").with_value(2)
    assert keyed == Record(2, 1000, key="a", partition=2, offset=7)
    assert record.value == 1


@pytest.mark.parametrize("bad", [1.5, "1000", True, None])
def test_timestamp_must_be_an_int(bad):
    with pytest.raises(TypeError):
        Record(1, bad)
