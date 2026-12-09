"""Tests for fmu.sumo.sim2sumo.maps."""

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from conftest import REEK_DATA_FILE
from fmu.datamodels.standard_results.enums import StandardResultName

from fmu.sumo.sim2sumo import maps
from fmu.sumo.sim2sumo.config import (
    DEFAULT_AVERAGE_PROPERTIES,
    ZONE_LAYER_MAPPING_RELATIVE_PATH,
    MapsConfig,
    Sim2SumoConfig,
)

REEK_ZONATION = {
    "UpperReek": [1, 5],
    "MidReek": [6, 10],
    "LowerReek": [11, 14],
}


class FakeDispatcher:
    """Collects the files that would be uploaded to Sumo."""

    def __init__(self) -> None:
        self.files: list = []

    def add(self, file) -> None:
        self.files.append(file)

    def metadata(self) -> list[dict]:
        return [file.metadata for file in self.files]


def _write_zone_layer_mapping(runpath: Path) -> Path:
    rows = [
        {"LAYER": layer, "ZONE": zone}
        for zone, (k1, k2) in REEK_ZONATION.items()
        for layer in range(k1, k2 + 1)
    ]
    path = runpath / ZONE_LAYER_MAPPING_RELATIVE_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def _write_zranges_yaml(runpath: Path) -> Path:
    path = runpath / "zonation.yml"
    content = {
        "zranges": [{zone: list(kr)} for zone, kr in REEK_ZONATION.items()]
    }
    path.write_text(yaml.safe_dump(content))
    return path


def _write_config(config_path: Path, maps_block: dict) -> None:
    content = yaml.safe_load(config_path.read_text())
    content["sim2sumo"] = {
        "datafile": [str(REEK_DATA_FILE)],
        "datatypes": ["maps"],
        "maps": maps_block,
    }
    config_path.write_text(yaml.safe_dump(content))


@pytest.fixture(name="maps_runpath")
def _fix_maps_runpath(ert_run_scratch_files, monkeypatch):
    runpath, _, config_path, _ = ert_run_scratch_files
    monkeypatch.chdir(runpath)
    return runpath, config_path


@pytest.fixture(name="synthetic_critical_saturations")
def _fix_synthetic_critical_saturations(monkeypatch):
    """Reek's INIT has SOWCR/SGCR but all values are undefined (-1e20).

    Replace them with constants so mobile maps can be tested.
    """
    original = maps.read_init_arrays

    def patched(init_path, grid, names):
        arrays = original(init_path, grid, names)
        for name, value in (("SOWCR", 0.2), ("SGCR", 0.05)):
            if name in arrays:
                arrays[name] = np.full_like(arrays[name], value)
        return arrays

    monkeypatch.setattr(maps, "read_init_arrays", patched)


def _surface_from_file(file):
    import io

    import xtgeo

    return xtgeo.surface_from_file(io.BytesIO(file.byte_string))


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #


def test_maps_config_defaults():
    cfg = MapsConfig()
    assert cfg.zonation is None
    assert cfg.template is None
    assert cfg.dates is None
    assert cfg.all_zones is True
    assert cfg.hc_thickness == ["oil", "gas"]
    assert cfg.mobile_hc_thickness == ["oil", "gas"]
    assert cfg.critical_saturation.oil == "sowcr"
    assert cfg.critical_saturation.gas == "sgcr"
    assert cfg.average == DEFAULT_AVERAGE_PROPERTIES
    assert cfg.tuning.zone_avg is True
    assert cfg.tuning.coarsen == 1


def test_maps_config_normalises_input():
    cfg = MapsConfig.model_validate(
        {
            "dates": ["2000-01-01", 20000701],
            "average": ["poro", "permx"],
            "mobile_hc_thickness": ["oil"],
            "critical_saturation": {"oil": "sogcr"},
        }
    )
    assert cfg.dates == ["20000101", "20000701"]
    assert cfg.average == ["PORO", "PERMX"]
    assert cfg.mobile_hc_thickness == ["oil"]
    assert cfg.critical_saturation.oil == "sogcr"
    assert cfg.critical_saturation.gas == "sgcr"


def test_maps_config_rejects_unknown_keys():
    with pytest.raises(ValueError):
        MapsConfig.model_validate({"xori": 0})


def test_sim2sumo_config_reads_maps_block(maps_runpath):
    _, config_path = maps_runpath
    _write_config(config_path, {"hc_thickness": ["oil"], "average": []})
    config = Sim2SumoConfig.from_global_variables(config_path)
    assert config.maps.hc_thickness == ["oil"]
    assert config.maps.average == []
    assert all("maps" in submods for submods in config.sim2sumo.values())


# --------------------------------------------------------------------------- #
# Zonation
# --------------------------------------------------------------------------- #


def test_load_zonation_from_zone_layer_mapping(maps_runpath):
    runpath, _ = maps_runpath
    _write_zone_layer_mapping(runpath)
    zonation = maps.load_zonation(MapsConfig(), runpath)
    assert zonation == {
        "UpperReek": [1, 2, 3, 4, 5],
        "MidReek": [6, 7, 8, 9, 10],
        "LowerReek": [11, 12, 13, 14],
    }


def test_load_zonation_from_zranges_yaml(maps_runpath):
    runpath, _ = maps_runpath
    path = _write_zranges_yaml(runpath)
    zonation = maps.load_zonation(MapsConfig(zonation=path), runpath)
    assert list(zonation) == ["UpperReek", "MidReek", "LowerReek"]
    assert zonation["LowerReek"] == [11, 12, 13, 14]


def test_load_zonation_returns_none_when_missing(maps_runpath, caplog):
    runpath, _ = maps_runpath
    caplog.set_level("INFO")
    assert maps.load_zonation(MapsConfig(), runpath) is None
    assert "Skipping maps" in caplog.text


def test_load_zonation_configured_file_missing_logs_error(
    maps_runpath, caplog
):
    runpath, _ = maps_runpath
    cfg = MapsConfig(zonation=Path("does_not_exist.yml"))
    assert maps.load_zonation(cfg, runpath) is None
    assert "not found" in caplog.text


# --------------------------------------------------------------------------- #
# End to end on Reek
# --------------------------------------------------------------------------- #


@pytest.mark.filterwarnings("ignore:Could not detect the case metadata")
def test_upload_maps_reek(maps_runpath, synthetic_critical_saturations):
    runpath, config_path = maps_runpath
    _write_zone_layer_mapping(runpath)
    _write_config(
        config_path,
        {
            "dates": ["20000101", "20010801"],
            "hc_thickness": ["oil"],
            "mobile_hc_thickness": ["oil", "gas"],
            "average": ["PORO", "PRESSURE", "NOTAPROP"],
        },
    )
    config = Sim2SumoConfig.from_global_variables(config_path)
    dispatcher = FakeDispatcher()

    maps.upload_maps(config, dispatcher)

    metadata = dispatcher.metadata()
    by_result: dict[str, list[dict]] = {}
    for meta in metadata:
        by_result.setdefault(
            meta["data"]["standard_result"]["name"], []
        ).append(meta)

    zones = len(REEK_ZONATION) + 1  # + "all"
    dates = 2
    hc = by_result[StandardResultName.simulator_hc_thickness.value]
    mobile = by_result[StandardResultName.simulator_mobile_hc_thickness.value]
    average = by_result[StandardResultName.simulator_property_surface.value]

    assert len(hc) == zones * dates  # oil only
    assert len(mobile) == zones * dates * 2  # oil and gas
    assert len(average) == zones + zones * dates  # PORO static + PRESSURE

    sample = hc[0]
    assert sample["data"]["content"] == "thickness"
    assert sample["data"]["standard_result"] == {
        "name": "simulator_hc_thickness",
        "fluid": "oil",
        "method": "use_porv",
        "zone_avg": True,
        "coarsen": 1,
    }
    assert sample["data"]["unit"] == "m"
    assert sample["data"]["time"]["t0"]["value"].startswith("20")
    assert sample["access"]["classification"] == "internal"
    assert sample["access"]["ssdl"]["rep_include"] is True
    assert sample["tracklog"][0]["sysinfo"]["source"]["name"] == (
        "fmu-sumo-sim2sumo"
    )
    assert sample["file"]["relative_path"].endswith(".gri")

    names = {meta["data"]["name"] for meta in hc}
    assert names == {*REEK_ZONATION, "all"}

    mobile_keywords = {
        (
            meta["data"]["standard_result"]["fluid"],
            meta["data"]["standard_result"]["critical_saturation"],
        )
        for meta in mobile
    }
    assert mobile_keywords == {("oil", "SOWCR"), ("gas", "SGCR")}

    poro = [m for m in average if m["data"]["tagname"] == "average_PORO"]
    pressure = [
        m for m in average if m["data"]["tagname"] == "average_PRESSURE"
    ]
    assert len(poro) == zones
    assert len(pressure) == zones * dates
    assert "time" not in poro[0]["data"]
    assert poro[0]["data"]["property"]["attribute"] == "porosity"
    assert poro[0]["data"]["standard_result"]["property"] == "PORO"
    assert pressure[0]["data"]["unit"] == "bar"
    assert pressure[0]["data"]["standard_result"]["property"] == "PRESSURE"

    # Uploaded bytes should be a non-empty surface
    assert all(file.size > 0 for file in dispatcher.files)

    # Mobile oil column must never exceed the total oil column
    def _key(meta):
        return (meta["data"]["name"], meta["data"]["time"]["t0"]["value"])

    total = {
        _key(f.metadata): _surface_from_file(f)
        for f in dispatcher.files
        if f.metadata["data"]["tagname"] == "oilthickness"
    }
    for f in dispatcher.files:
        if f.metadata["data"]["tagname"] != "mobile_oilthickness":
            continue
        mobile = _surface_from_file(f).values.filled(0.0)
        reference = total[_key(f.metadata)].values.filled(0.0)
        assert np.all(mobile <= reference + 1e-6)
        assert mobile.sum() < reference.sum()


@pytest.mark.filterwarnings("ignore:Could not detect the case metadata")
def test_upload_maps_skips_undefined_critical_saturation(maps_runpath, caplog):
    """Reek writes SOWCR as -1e20 (undefined): no mobile oil maps."""
    runpath, config_path = maps_runpath
    caplog.set_level("INFO")
    _write_zone_layer_mapping(runpath)
    _write_config(
        config_path,
        {
            "dates": ["20000101"],
            "hc_thickness": [],
            "mobile_hc_thickness": ["oil"],
            "average": [],
        },
    )
    config = Sim2SumoConfig.from_global_variables(config_path)
    dispatcher = FakeDispatcher()

    maps.upload_maps(config, dispatcher)

    assert dispatcher.files == []
    assert "SOWCR has no valid values" in caplog.text


@pytest.mark.filterwarnings("ignore:Could not detect the case metadata")
def test_upload_maps_values_are_physical(maps_runpath):
    runpath, config_path = maps_runpath
    _write_zone_layer_mapping(runpath)
    _write_config(
        config_path,
        {
            "dates": ["20000101"],
            "hc_thickness": ["oil"],
            "mobile_hc_thickness": [],
            "average": ["PORO"],
            "all_zones": False,
            "tuning": {"zone_avg": False},
        },
    )
    config = Sim2SumoConfig.from_global_variables(config_path)
    dispatcher = FakeDispatcher()

    maps.upload_maps(config, dispatcher)

    for file in dispatcher.files:
        values = _surface_from_file(file).values.compressed()
        assert values.size > 0
        assert np.all(values >= 0.0)
        if file.metadata["data"]["content"] == "property":
            assert np.all(values <= 1.0)  # porosity


def test_upload_maps_skipped_when_not_enabled(maps_runpath):
    _, config_path = maps_runpath
    config = Sim2SumoConfig.from_global_variables(config_path)
    assert all("maps" not in s for s in config.sim2sumo.values())
    dispatcher = FakeDispatcher()
    maps.upload_maps(config, dispatcher)
    assert dispatcher.files == []


def test_upload_maps_never_raises(maps_runpath, monkeypatch, caplog):
    runpath, config_path = maps_runpath
    _write_zone_layer_mapping(runpath)
    _write_config(config_path, {})
    config = Sim2SumoConfig.from_global_variables(config_path)

    def boom(*_args, **_kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(maps, "make_template", boom)
    maps.upload_maps(config, FakeDispatcher())
    assert "skipped: boom" in caplog.text
