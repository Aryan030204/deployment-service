import pytest

from scripts import tenant_cleanup as tc


@pytest.mark.parametrize("name", ["ACME", "TEST BRAND", "A_B-2"])
def test_valid_db_names(name):
    assert tc.validate_db_name(name) == name


@pytest.mark.parametrize("name", ["", "a`b", "a.b", "../x", "mysql", "INFORMATION_SCHEMA", "master", "x" * 65])
def test_invalid_db_names(name):
    with pytest.raises(ValueError):
        tc.validate_db_name(name)


def test_brand_id_variants_cover_int_and_str():
    assert tc.brand_id_variants("4") == ["4", 4]
    assert tc.brand_id_variants("test_id") == ["test_id"]


def test_strict_filters_require_both_id_and_db():
    assert tc._tenant_filter("4", "AJMAL", None, strict=True) == {"brand_num": {"$in": ["4", 4]}, "database": "AJMAL"}
    assert tc._pipelinecreds_filter("4", "AJMAL", None, strict=True) == {
        "brand_id": {"$in": ["4", 4]}, "db_database": "AJMAL"}


def test_loose_filters_match_any_identifier():
    flt = tc._pipelinecreds_filter("4", "AJMAL", "AJMAL", strict=False)
    assert {"brand_name": "AJMAL"} in flt["$or"]
