"""Each Repository caches query results on itself, not process-wide."""

from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine

from nrf_impact_core import timings
from nrf_impact_core.config import SpatialCacheConfig
from nrf_impact_core.repository import Repository, clear_spatial_caches


def _repository(monkeypatch: pytest.MonkeyPatch, rows: list) -> Repository:
    """A Repository whose lookup query returns `rows` and counts its calls."""
    repository = Repository(create_engine("sqlite://"))
    repository.queries = 0

    def execute_query(stmt, as_gdf=False):
        repository.queries += 1
        return rows

    monkeypatch.setattr(repository, "execute_query", execute_query)
    return repository


def test_lookup_table_is_read_once_per_name_and_version(monkeypatch):
    repository = _repository(monkeypatch, [SimpleNamespace(data=[{"code": 1}])])

    with timings.collect() as collected:
        first = repository.load_lookup_table("wwtw_lookup", 1)
        second = repository.load_lookup_table("wwtw_lookup", 1)
        repository.load_lookup_table("wwtw_lookup", 2)

    assert second is first
    assert first["code"].tolist() == [1]
    assert repository.queries == 2
    assert "lookup_cache_miss=2 lookup_cache_hit=1" in collected.summary()


def test_missing_lookup_row_raises(monkeypatch):
    repository = _repository(monkeypatch, [])

    with pytest.raises(ValueError, match="no lookup_table row"):
        repository.load_lookup_table("wwtw_lookup", 3)


def test_repositories_do_not_share_cached_results(monkeypatch):
    rows = [SimpleNamespace(data=[{"code": 1}])]
    first = _repository(monkeypatch, rows)
    second = _repository(monkeypatch, rows)

    first.load_lookup_table("wwtw_lookup", 1)
    second.load_lookup_table("wwtw_lookup", 1)

    assert first.queries == 1
    assert second.queries == 1


def test_clear_spatial_caches_clears_every_repository(monkeypatch):
    rows = [SimpleNamespace(data=[{"code": 1}])]
    repositories = [_repository(monkeypatch, rows) for _ in range(2)]
    for repository in repositories:
        repository.load_lookup_table("wwtw_lookup", 1)
        repository._land_use_cache["key"] = "result"
        repository._intersection_cache["key"] = "result"

    clear_spatial_caches()

    for repository in repositories:
        assert len(repository._land_use_cache) == 0
        assert len(repository._intersection_cache) == 0
        repository.load_lookup_table("wwtw_lookup", 1)
        assert repository.queries == 2


def test_cache_config_sets_the_cache_size():
    repository = Repository(
        create_engine("sqlite://"), SpatialCacheConfig(max_size=7, ttl_seconds=60)
    )

    assert repository._land_use_cache.maxsize == 7
    assert repository._intersection_cache.ttl == 60


def test_from_url_builds_its_own_engine():
    repository = Repository.from_url("sqlite://", echo=True)

    assert str(repository.engine.url) == "sqlite://"
    assert repository.engine.echo is True
    repository.close()
