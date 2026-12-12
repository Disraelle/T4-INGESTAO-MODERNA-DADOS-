"""Testes unitários (sem Mongo/Spark): qualidade R8, watermark, hash e idempotência da Bronze local."""
import datetime
import json

import pytest

from src.config import CollectionParams
from src.extractor import MongoExtractor, parse_watermark
from src.local_backend import LocalBronzeWriter
from src.quality import Metrics, evaluate

CFG = {
    "target": {"partition_column": "_ingestion_date"},
    "schema": {"quarantine_table": "bronze.quarantine"},
    "quality": {"max_divergence_pct": 0.0, "fail_divergence_pct": 1.0,
                "max_null_key_pct": 0.0, "max_duplicate_key_pct": 0.0},
}


def test_quality_success():
    assert evaluate(Metrics(10, 10, inseridos=10), CFG).status == "SUCCESS"


def test_quality_partial_e_failed():
    assert evaluate(Metrics(1000, 995, inseridos=995), CFG).status == "PARTIAL"   # 0,5%
    assert evaluate(Metrics(100, 90, inseridos=90), CFG).status == "FAILED"       # 10%


def test_quality_quarentena_e_duplicado_viram_partial():
    assert evaluate(Metrics(10, 10, inseridos=9, quarentena=1), CFG).status == "PARTIAL"
    assert evaluate(Metrics(10, 10, inseridos=9, duplicados_lote=1), CFG).status == "PARTIAL"


def test_watermark_parse_e_filtro():
    p = CollectionParams("db", "comments", "incremental", "date", "bronze.comments")
    wm = parse_watermark("2020-01-02T03:04:05", "datetime")
    assert wm == datetime.datetime(2020, 1, 2, 3, 4, 5)
    assert MongoExtractor.build_filter(p, "2020-01-02T03:04:05") == {"date": {"$gt": wm}}
    assert MongoExtractor.build_filter(p, None) == {}
    assert parse_watermark("2015-09-17 17:31:50.663", "string") == "2015-09-17 17:31:50.663"


def test_incremental_sem_watermark_field_falha():
    with pytest.raises(ValueError):
        CollectionParams("db", "c", "incremental", None, "bronze.c")


def test_bronze_idempotente_quarentena_e_hash(tmp_path):
    p = CollectionParams("db", "t", "full", None, "bronze.t")
    f = tmp_path / "t.jsonl"
    docs = [json.dumps({"_id": "1", "a": 1}), json.dumps({"_id": "2", "a": "x"}),
            json.dumps({"_id": "2", "a": "x"}), "{quebrado", json.dumps({"sem_id": 1})]
    f.write_text("\n".join(docs) + "\n", encoding="utf-8")
    w = LocalBronzeWriter(str(tmp_path / "lake"), CFG)

    r1 = w.load(str(f), p, "run-1")
    assert (r1["total"], r1["inseridos"], r1["duplicados_lote"], r1["quarentena"]) == (5, 2, 1, 2)

    r2 = w.load(str(f), p, "run-2")                       # reprocessar o mesmo arquivo
    assert r2["inseridos"] == 0 and r2["ignorados"] == 2

    f.write_text(json.dumps({"_id": "1", "a": 99}) + "\n", encoding="utf-8")   # doc alterado
    assert w.load(str(f), p, "run-3")["inseridos"] == 1   # nova versão, histórico preservado
