from functools import reduce

import pytest

from rivulet.aggregates import (
    Count,
    CountDistinct,
    Max,
    Mean,
    Min,
    Multi,
    Sum,
    TopK,
    parse_aggregate,
)
from rivulet.errors import ConfigError, FieldError


def fold(aggregate, values):
    return aggregate.result(reduce(aggregate.add, values, aggregate.create()))


def test_count():
    assert fold(Count(), ["a", "b", None]) == 3
    assert fold(Count(), []) == 0


def test_count_of_a_field_skips_none():
    values = [{"email": "a@x"}, {"email": None}, {"email": "b@x"}]
    assert fold(Count("email"), values) == 2


def test_sum_of_values_and_of_a_field():
    assert fold(Sum(), [1, 2, 3]) == 6
    assert fold(Sum("amount"), [{"amount": 2}, {"amount": 5}]) == 7
    assert fold(Sum(lambda v: v * 10), [1, 2]) == 30


def test_sum_skips_none():
    assert fold(Sum("amount"), [{"amount": None}, {"amount": 4}]) == 4


def test_sum_reads_attributes():
    class Order:
        def __init__(self, amount):
            self.amount = amount

    assert fold(Sum("amount"), [Order(3), Order(4)]) == 7


def test_min_and_max():
    values = [{"t": 5}, {"t": -2}, {"t": 9}, {"t": None}]
    assert fold(Min("t"), values) == -2
    assert fold(Max("t"), values) == 9
    assert fold(Min("t"), []) is None


@pytest.mark.parametrize(
    "aggregate", [Count(), Sum(), Min(), Max(), Mean(), CountDistinct(), TopK(2)]
)
def test_merge_matches_a_single_fold(aggregate):
    values = [4, 8, 15, 16, 23, 42]
    left = reduce(aggregate.add, values[:2], aggregate.create())
    right = reduce(aggregate.add, values[2:], aggregate.create())
    merged = aggregate.merge(left, right)
    assert aggregate.result(merged) == fold(aggregate, values)


def test_mean():
    assert fold(Mean(), [1, 2, 3, 4]) == 2.5
    assert fold(Mean("x"), [{"x": None}, {"x": 3}]) == 3
    assert fold(Mean(), []) is None


def test_count_distinct():
    assert fold(CountDistinct(), ["a", "b", "a", None, "c", "b"]) == 3
    assert fold(CountDistinct("user"), [{"user": 1}, {"user": 1}]) == 1


def test_count_distinct_merges_overlapping_sets():
    agg = CountDistinct()
    left = reduce(agg.add, "abc", agg.create())
    right = reduce(agg.add, "bcd", agg.create())
    assert agg.result(agg.merge(left, right)) == 4


def test_merge_with_empty():
    assert Min().merge(None, 3) == 3
    assert Max().merge(3, None) == 3


def test_field_must_be_usable():
    with pytest.raises(TypeError):
        Sum(5)


def test_repr():
    assert repr(Count()) == "Count()"
    assert repr(Sum("amount")) == "Sum('amount')"


@pytest.mark.parametrize(
    "spec, label",
    [
        ("count", "count"),
        ("count:email", "count_email"),
        ("sum:amount", "sum_amount"),
        ("DISTINCT:user", "distinct_user"),
    ],
)
def test_parse_aggregate(spec, label):
    assert parse_aggregate(spec).label == label


@pytest.mark.parametrize(
    "spec", ["median:x", "sum", "", "topk:page", "topk:0:page", "topk:3"]
)
def test_parse_aggregate_rejects(spec):
    with pytest.raises(ConfigError):
        parse_aggregate(spec)


def test_label_of_a_callable_field_is_the_name():
    assert Sum(lambda v: v).label == "sum"


def test_topk():
    pages = ["/", "/a", "/", "/b", "/a", "/", None]
    assert fold(TopK(2), pages) == [("/", 3), ("/a", 2)]
    assert fold(TopK(10), pages) == [("/", 3), ("/a", 2), ("/b", 1)]
    assert fold(TopK(1, "page"), [{"page": "/x"}]) == [("/x", 1)]


def test_topk_merges_counts():
    agg = TopK(1)
    left = reduce(agg.add, ["a", "a", "b"], agg.create())
    right = reduce(agg.add, ["b", "b"], agg.create())
    assert agg.result(agg.merge(left, right)) == [("b", 3)]


@pytest.mark.parametrize("k", [0, -1, 1.5, True])
def test_topk_needs_a_positive_k(k):
    with pytest.raises(ConfigError):
        TopK(k)


def test_multi():
    agg = Multi({"n": Count(), "total": Sum("x"), "top": TopK(1, "x")})
    values = [{"x": 2}, {"x": 3}, {"x": 2}]
    assert fold(agg, values) == {"n": 3, "total": 7, "top": [(2, 2)]}
    left = reduce(agg.add, values[:1], agg.create())
    right = reduce(agg.add, values[1:], agg.create())
    assert agg.result(agg.merge(left, right)) == fold(agg, values)


def test_multi_needs_parts():
    with pytest.raises(ConfigError):
        Multi({})


ALL = [
    Count(),
    Sum("x"),
    Min("x"),
    Max("x"),
    Mean("x"),
    CountDistinct("x"),
    TopK(2, "x"),
    Multi({"n": Count(), "mean": Mean("x")}),
]


@pytest.mark.parametrize("aggregate", ALL, ids=repr)
def test_state_round_trips(aggregate):
    values = [{"x": v} for v in ["b", "a", "b", "c"]]
    if aggregate.name in ("sum", "mean", "multi"):
        values = [{"x": v} for v in [3, 1, 4, 1]]
    acc = reduce(aggregate.add, values, aggregate.create())
    restored = aggregate.from_state(aggregate.to_state(acc))
    assert aggregate.result(restored) == aggregate.result(acc)
    more = aggregate.add(restored, values[0])
    assert aggregate.result(more) == fold(aggregate, values + values[:1])


def test_distinct_state_is_sorted():
    agg = CountDistinct()
    acc = reduce(agg.add, ["b", "a", "c"], agg.create())
    assert agg.to_state(acc) == ["a", "b", "c"]


def test_a_missing_field_names_the_field_and_the_value():
    with pytest.raises(FieldError, match="no field 'amount' in {'price': 3}"):
        fold(Sum("amount"), [{"price": 3}])
    with pytest.raises(FieldError, match="no field 'amount' in 5"):
        fold(Sum("amount"), [5])


def test_long_values_are_shortened_in_the_message():
    with pytest.raises(FieldError) as info:
        fold(Max("x"), [{"y": "z" * 200}])
    assert len(str(info.value)) < 120
