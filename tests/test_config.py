"""Tests for fmu.sumo.sim2sumo.config."""

from pathlib import Path
from shutil import copytree

import pytest
from conftest import CONFIG_PATH, REEK_REAL1

from fmu.sumo.sim2sumo._special_treatments import (
    DEFAULT_RST_PROPS,
    DEFAULT_SUBMODULES,
)
from fmu.sumo.sim2sumo.config import Sim2SumoConfig, _build_sim2sumo_config

NR_DEFAULT_SUBMODULES = len(DEFAULT_SUBMODULES)


@pytest.mark.parametrize(
    "config,nrdatafiles,nrsubmodules",
    [
        ({}, 5, NR_DEFAULT_SUBMODULES),
        (
            {"datafile": [{"3_R001_REEK": ["summary"]}]},
            1,
            1,
        ),
        (
            {"datafile": [{"3_R001_REEK": ["summary", "rft"]}]},
            1,
            2,
        ),
        (
            {"datafile": ["3_R001_REEK", "OOGRE_PF.in"]},
            2,
            NR_DEFAULT_SUBMODULES,
        ),
        ({"datafile": ["3_R001_REEK"]}, 1, NR_DEFAULT_SUBMODULES),
        ({"datafile": ["3_R001_REEK-1.DATA"]}, 1, NR_DEFAULT_SUBMODULES),
        ({"datafile": ["OOGRE_IX.afi"]}, 1, NR_DEFAULT_SUBMODULES),
        ({"datafile": ["opm/model/OOGRE_OPM.DATA"]}, 1, NR_DEFAULT_SUBMODULES),
        ({"datatypes": ["grid"]}, 5, 1),
    ],
)
def test_create_build_sim2sumo_config(
    config, nrdatafiles, nrsubmodules, tmp_path, monkeypatch
):
    real1 = tmp_path / "realization-1/iter-0"
    copytree(REEK_REAL1, real1)
    monkeypatch.chdir(real1)

    sim2sumoconfig = _build_sim2sumo_config(config)
    assert len(sim2sumoconfig) == nrdatafiles, (
        f"{sim2sumoconfig.keys()} expected to have len {nrdatafiles} datafiles"
    )
    for submod, subdict in sim2sumoconfig.items():
        assert len(subdict) == nrsubmodules, (
            f"{subdict} for {submod} expected to have {nrsubmodules} submodules"
        )


def test_create_config_returns_sim2sumo_config(scratch_files, monkeypatch):
    """from_config_path returns a Sim2SumoConfig with sim2sumo settings."""
    monkeypatch.chdir(scratch_files[0])
    config = Sim2SumoConfig.from_config_path(CONFIG_PATH)

    assert isinstance(config, Sim2SumoConfig)
    assert len(config.sim2sumo) > 0


def test_create_config_sim2sumo_options_match_yaml(scratch_files, monkeypatch):
    """The sim2sumo options extracted by Sim2SumoConfig match what's in the YAML."""
    monkeypatch.chdir(scratch_files[0])
    config = Sim2SumoConfig.from_config_path(CONFIG_PATH)

    for submods in config.sim2sumo.values():
        assert set(submods.keys()) == {"summary", "rft", "satfunc", "grid"}
        assert submods["grid"]["rstprops"] == DEFAULT_RST_PROPS


def test_missing_config_path_logs_warning_and_uses_defaults(
    scratch_files, monkeypatch, caplog
):
    """Missing config path should warn and fall back to default behavior."""
    monkeypatch.chdir(scratch_files[0])

    config = Sim2SumoConfig.from_config_path(Path("missing-config.yml"))

    assert "Config file missing-config.yml was not found" in caplog.text
    assert len(config.sim2sumo) > 0
    for submods in config.sim2sumo.values():
        assert len(submods) == NR_DEFAULT_SUBMODULES
