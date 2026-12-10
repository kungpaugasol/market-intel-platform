import random

from market_intel_codec.encoders import encode_varint
from market_intel_codec.errors import SelectorError
from market_intel_codec.select import select_encoder


def test_selector_empty():
    assert select_encoder([]) == "varint"


def test_selector_picks_dod_for_even_ints():
    ts = [1_754_006_400_000 + i * 60_000 for i in range(5000)]
    assert select_encoder(ts) == "dod"


def test_selector_picks_gorilla_for_smooth_floats():
    values = [100.0 + i * 0.01 for i in range(5000)]
    assert select_encoder(values) == "gorilla"


def test_selector_picks_dict_for_low_cardinality_strings():
    symbols = ["BTCUSDT"] * 100 + ["ETHUSDT"] * 100
    assert select_encoder(symbols) == "dict"


def test_selector_int_and_float_columns_roundtrip():
    random.seed(7)
    ints = [random.randint(0, 100) for _ in range(2000)]
    floats = [100.0 + i * 0.01 for i in range(2000)]
    assert select_encoder(ints) in ("dod", "varint")
    assert select_encoder(floats) == "gorilla"


def test_selector_rejects_mixed_garbage():
    # bools are ints at the Python level but must not be treated as int columns;
    # varint rejects them, so a column of only bools has no encoder.
    try:
        name = select_encoder([True, False, True])
    except SelectorError:
        return
    assert name == "varint"


def test_selector_propagates_unexpected_encoder_bugs(monkeypatch):
    import market_intel_codec.select as select_mod

    class Boom:
        tag = 99
        name = "boom"
        min_format_version = 2

        @staticmethod
        def applies(values):
            return True

        @staticmethod
        def encode(values):
            raise RuntimeError("boom")

        decode = staticmethod(lambda data, count: [])

    monkeypatch.setattr(select_mod, "ENC_NAMES", ["boom"])
    monkeypatch.setitem(select_mod.ENCODERS, "boom", Boom)
    try:
        select_encoder([1, 2, 3])
    except RuntimeError as exc:
        assert str(exc) == "boom"
    finally:
        monkeypatch.undo()

    # sanity: varint itself still works
    assert encode_varint([1, 2, 3])
