import copy

from python.extract.fmdb.hashing import record_hash


def base():
    return {
        "id": 1,
        "name": "A Player",
        "age": 24,
        "updated": "2026-12-01T00:00:00Z",
        "currentWage": {
            "amount": 6000,
            "currency": "GBP",
            "amountEUR": 7000,
            "amountUSD": 7500,
            "conversionRate": 1.16,
            "rateFromDifferentYear": False,
        },
        "permanentClubContract": {
            "dateFrom": "2024-07-01",
            "dateTo": "2027-06-30",
            "yearsLeft": 1.5,
            "yearsLeftReadable": "1 year 6 months",
        },
        "kits": [{"season": "25", "svgUrl": "https://x/a.svg"}],
        "imageurl": "https://x/i.png",
    }


def test_age_change_same_hash():
    b = base(); b["age"] = 25
    assert record_hash(base()) == record_hash(b)


def test_nested_years_left_change_same_hash():
    b = base()
    b["permanentClubContract"]["yearsLeft"] = 1.4
    b["permanentClubContract"]["yearsLeftReadable"] = "1 year 5 months"
    assert record_hash(base()) == record_hash(b)


def test_currency_conversion_change_same_hash():
    b = base()
    w = b["currentWage"]
    w["amountEUR"], w["amountUSD"], w["conversionRate"] = 1, 2, 3
    w["rateFromDifferentYear"] = True
    assert record_hash(base()) == record_hash(b)


def test_url_change_in_list_same_hash():
    b = base()
    b["kits"][0]["svgUrl"] = "https://y/b.svg"
    b["imageurl"] = "https://y/j.png"
    assert record_hash(base()) == record_hash(b)


def test_wage_change_new_hash():
    b = base(); b["currentWage"]["amount"] = 7000
    assert record_hash(base()) != record_hash(b)


def test_contract_date_change_new_hash():
    b = base(); b["permanentClubContract"]["dateTo"] = "2028-06-30"
    assert record_hash(base()) != record_hash(b)


def test_key_order_irrelevant():
    a = base()
    b = dict(reversed(list(base().items())))
    assert record_hash(a) == record_hash(b)


def test_input_not_mutated():
    a = base(); snap = copy.deepcopy(a)
    record_hash(a)
    assert a == snap
