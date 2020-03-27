from rivulet.records import Record
from rivulet.sources import ListSource


def test_list_source_numbers_offsets():
    source = ListSource([Record("a", 5), Record("b", 6, offset=40)])
    assert [(r.value, r.offset) for r in source] == [("a", 0), ("b", 40)]
    assert len(source) == 2


def test_list_source_can_be_read_twice():
    source = ListSource([Record("a", 5)])
    assert list(source) == list(source)


def test_from_values_reads_the_timestamp_field():
    source = ListSource.from_values([{"t": 9, "x": 1}], timestamp="t")
    (record,) = source
    assert record.timestamp == 9
    assert record.value == {"t": 9, "x": 1}
