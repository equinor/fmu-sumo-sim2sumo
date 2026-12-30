"""Test utility ecl2csv"""

import datetime
import logging
import os
from datetime import date
from io import BytesIO
from pathlib import Path
from time import sleep
from unittest.mock import Mock, patch

import httpx
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import REEK_DATA_FILE, REEK_REAL0, REEK_REAL1
from fmu.sumo.uploader import SumoConnection
from numpy.ma import allclose, allequal
from xtgeo import GridProperty, gridproperty_from_file

from fmu.sumo.sim2sumo import grid3d, tables
from fmu.sumo.sim2sumo._special_treatments import (
    DEFAULT_RST_PROPS,
    SUBMODULES,
    _define_submodules,
    convert_to_arrow,
)
from fmu.sumo.sim2sumo._units import (
    get_all_properties_units,
    get_datafile_unit_system,
)
from fmu.sumo.sim2sumo.common import (
    Dispatcher,
    find_datafiles,
    find_datefield,
    get_case_uuid,
    nodisk_upload,
)
from fmu.sumo.sim2sumo.config import Sim2SumoConfig
from fmu.sumo.sim2sumo.inplace_volumes import (
    _filter_to_first_date,
    _get_fipreport_sr_format,
    extract_simulator_inplace,
)
from fmu.sumo.sim2sumo.nnc_flows import create_upload_nnc_flows_tables

DROGON_FIPREPORT = Path(__file__).parent / "data" / "drogon-fipreports.parquet"
DROGON_NNC_FLOWS_UNRST = Path(__file__).parent / "data" / "DROGON-NNC-FLOWS.UNRST"
SLEEP_TIME = 3


def check_sumo(case_uuid, class_type, expected_count, sumo):
    sleep(SLEEP_TIME)

    results = sumo.post(
        "/search",
        json={
            "query": {
                "bool": {
                    "must": [
                        {
                            "term": {
                                "fmu.case.uuid.keyword": {"value": case_uuid}
                            }
                        },
                        {"term": {"class.keyword": class_type}},
                    ],
                    "must_not": [
                        {"term": {"_sumo.hidden": {"value": "true"}}},
                        {"term": {"class.keyword": "case"}},
                    ],
                }
            },
            "size": expected_count,
            "track_total_hits": True,
            "_source": False,
        },
    ).json()

    total_hits = results["hits"]["total"]["value"]
    assert total_hits == expected_count, (
        f"Supposed to upload {expected_count}, but actual were {total_hits}"
    )

    for hit in results["hits"]["hits"]:
        object_id = hit["_id"]
        delete_res = sumo.delete(f"/objects('{object_id}')")
        try:
            res = sumo.poll(delete_res)
            assert res.status_code == 200, (
                f"Failed to delete object {object_id} when cleaning up test"
            )
        except httpx.HTTPStatusError as err:
            assert False, (
                f"Failed to delete object {object_id} with err: {err.response.text}"
            )


@pytest.mark.parametrize(
    "datestring,expected_result",
    [("bababdbbdd_20240508", "20240508"), ("nodatestring", None)],
)
def test_find_datefield(datestring, expected_result):
    assert find_datefield(datestring) == expected_result


@pytest.mark.parametrize(
    "string,expected_result",
    [("SWAT_20191001", "SWAT"), ("PERMX", "PERMX")],
)
def test_sanitise_gridprop_name(string, expected_result):
    assert grid3d.sanitise_gridprop_name(string) == expected_result


def test_get_case_uuid(case_uuid, scratch_files, monkeypatch):
    real0 = scratch_files[0]
    monkeypatch.chdir(real0)
    uuid = get_case_uuid(real0, parent_level=1)
    assert uuid == case_uuid


def test_Dispatcher(case_uuid, token, scratch_files, monkeypatch):
    disp = Dispatcher(scratch_files[2], "dev", token=token)
    monkeypatch.chdir(scratch_files[0])
    assert disp._parentid == case_uuid
    assert isinstance(disp._conn, SumoConnection)
    disp.finish()


def test_xtgeo_2_bytestring(eightfipnum):
    bytestr = grid3d.xtgeo_2_bytestring(eightfipnum)
    assert isinstance(bytestr, bytes)


def test_table_2_bytestring(reekrft):
    bytestr = tables.table_2_bytestring(reekrft)
    assert isinstance(bytestr, bytes)


def test_convert_xtgeo_to_sumo_file(
    eightfipnum,
    scratch_files,
    s2s_config,
    case_uuid,
    sumo,
    monkeypatch,
    token,
):
    monkeypatch.chdir(scratch_files[0])

    property_units = get_all_properties_units("METRIC")

    # Not linking geometry since we don't want to write grid to disk in test
    metadata = grid3d.generate_gridproperty_meta(
        scratch_files[1],
        eightfipnum,
        property_units,
        s2s_config,
        scratch_files[3],
    )
    file = grid3d.convert_xtgeo_to_sumo_file(eightfipnum, metadata)
    sumo_conn = SumoConnection(env="dev", token=token)
    nodisk_upload([file], case_uuid, env="dev", connection=sumo_conn)
    sleep(SLEEP_TIME)
    obj = get_sumo_object(sumo, case_uuid, "FIPNUM", "EIGHTCELLS")
    prop = gridproperty_from_file(obj)
    assert isinstance(prop, GridProperty), (
        f"obj should be xtgeo.GridProperty but is {type(prop)}"
    )
    assert allclose(prop.values, eightfipnum.values)
    assert allequal(prop.values, eightfipnum.values)


def test_convert_table_2_sumo_file(
    reekrft, scratch_files, s2s_config, case_uuid, sumo, monkeypatch, token
):
    monkeypatch.chdir(scratch_files[0])

    file = tables.convert_table_2_sumo_file(
        scratch_files[1], reekrft, "rft", s2s_config
    )[0]

    sumo_conn = SumoConnection(env="dev", token=token)
    nodisk_upload([file], case_uuid, env="dev", connection=sumo_conn)
    sleep(SLEEP_TIME)
    obj = get_sumo_object(sumo, case_uuid, "EIGHTCELLS", "rft")
    table = pq.read_table(obj)
    assert isinstance(table, pa.Table), (
        f"obj should be pa.Table but is {type(table)}"
    )
    assert table == reekrft
    check_sumo(case_uuid, "table", 1, sumo)


def get_sumo_object(sumo, case_uuid, name, tagname):
    path = f"/objects('{case_uuid}')/search"
    results = sumo.get(
        path, f"$query=data.name:{name} AND data.tagname:{tagname}"
    ).json()
    obj_id = results["hits"]["hits"][0]["_id"]
    obj = BytesIO(sumo.get(f"/objects('{obj_id}')/blob").content)
    return obj


def test_generate_grid3d_meta(
    scratch_files, xtgeogrid, s2s_config, monkeypatch
):
    monkeypatch.chdir(scratch_files[0])
    meta = grid3d.generate_grid3d_meta(scratch_files[1], xtgeogrid, s2s_config)
    assert isinstance(meta, dict)


def test_get_datafile_unit_system(scratch_files, monkeypatch):
    monkeypatch.chdir(scratch_files[0])
    unit_system = get_datafile_unit_system(scratch_files[1])
    assert unit_system == "METRIC"


def test_generate_gridproperty_meta(
    scratch_files, eightfipnum, s2s_config, monkeypatch
):
    monkeypatch.chdir(scratch_files[0])
    property_units = get_all_properties_units("METRIC")
    # Not linking geometry since we don't want to write grid to disk in test
    meta = grid3d.generate_gridproperty_meta(
        scratch_files[1],
        eightfipnum,
        property_units,
        s2s_config,
        scratch_files[3],
    )
    assert isinstance(meta, dict)


def test_upload_init(
    scratch_files, xtgeogrid, s2s_config, sumo, token, monkeypatch
):
    monkeypatch.chdir(scratch_files[0])
    disp = Dispatcher(scratch_files[1], "dev", token=token)
    expected_results = 5  # DEPTH, TRANX, TRANY, TRANZ and FIPNUM
    property_units = get_all_properties_units("METRIC")
    # Not linking geometry since we don't want to write grid to disk in test
    grid3d.upload_init(
        str(scratch_files[1]).replace(".DATA", ".INIT"),
        xtgeogrid,
        property_units,
        s2s_config,
        disp,
        scratch_files[3],
    )
    uuid = disp.parentid
    disp.finish()
    check_sumo(uuid, "cpgrid_property", expected_results, sumo)


def test_get_all_restart_properties(scratch_files, xtgeogrid):
    restart_path = str(scratch_files[1]).replace(".DATA", ".UNRST")
    props_all = grid3d._get_all_restart_properties(restart_path, xtgeogrid)

    props_all_set = set(props_all)
    props_all_expected = {
        "PRESSURE",
        "SWAT",
        "OIL_VISC",
        "OIL_DEN",
        "1OVERBO",
        "DBOPO",
        "WAT_VISC",
        "WAT_DEN",
        "1OVERBW",
        "DBWPO",
        "AMATRIX",
        "WATKR",
        "OILKR",
        "SOIL",
    }

    differences = props_all_expected ^ props_all_set

    assert set(props_all) == set(props_all_expected), (
        f"Expected properties and extracted properties lists do not match. These properties are not found in both lists: {differences}"
    )


def test_get_restart_properties(scratch_files, xtgeogrid, s2s_config):
    restart_path = str(scratch_files[1]).replace(".DATA", ".UNRST")
    prop_names = grid3d.get_restart_properties(
        restart_path, xtgeogrid, s2s_config.sim2sumo[scratch_files[1]]
    )

    # Testing using default restart properties
    assert set(prop_names) == set(DEFAULT_RST_PROPS), (
        f"Extracted properties ({prop_names}) do not match the expected default properties ({DEFAULT_RST_PROPS})"
    )


def test_upload_restart(
    scratch_files, xtgeogrid, s2s_config, sumo, token, monkeypatch
):
    monkeypatch.chdir(scratch_files[0])
    disp = Dispatcher(scratch_files[1], "dev", token=token)
    expected_results = 9  # SOIL, SWAT and PRESSURE x3 timesteps
    restart_path = str(scratch_files[1]).replace(".DATA", ".UNRST")
    property_units = get_all_properties_units("METRIC")
    # Not linking geometry since we don't want to write grid to disk in test

    # For EIGHTCELLS.DATA (scratch_files[1]):
    # Four restart properties are requested by default (SGAS, SOIL, SWAT, PRESSURE)
    # There is no gas in the model, so the SGAS property is not created in xtgeo,
    # which means only 3/4 properties are extracted.
    # There are 3 timesteps for this restart file.
    # This gives 3 extracted properties * 3 timesteps = 9 expected results
    # If the default restart properties change, or a restart file with a different
    # number of timesteps or phase (gas/oil/water) is used, expected_results will
    # change

    grid3d.upload_restart(
        restart_path,
        xtgeogrid,
        property_units,
        grid3d.get_timesteps(restart_path, xtgeogrid),
        s2s_config,
        scratch_files[1],
        disp,
        scratch_files[3],
    )
    uuid = disp.parentid
    disp.finish()
    check_sumo(uuid, "cpgrid_property", expected_results, sumo)


def test_upload_tables_from_simulation_run(
    scratch_files, s2s_config, sumo, token, monkeypatch
):
    monkeypatch.chdir(scratch_files[0])

    disp = Dispatcher(scratch_files[1], "dev", token=token)
    expected_results = 2
    tables.upload_tables_from_simulation_run(
        REEK_DATA_FILE,
        {"summary": {"arrow": True}, "rft": {"arrow": True}},
        s2s_config,
        disp,
    )
    uuid = disp.parentid
    disp.finish()
    check_sumo(uuid, "table", expected_results, sumo)


def test_upload_simulation_run(
    scratch_files, s2s_config, sumo, token, monkeypatch
):
    monkeypatch.chdir(scratch_files[0])
    disp = Dispatcher(scratch_files[1], "dev", token=token)

    expected_cpgrid = 1
    expected_cpgrid_property = 14
    grid3d.upload_simulation_run(scratch_files[1], s2s_config, disp)
    uuid = disp.parentid
    disp.finish()
    check_sumo(uuid, "cpgrid", expected_cpgrid, sumo)
    check_sumo(uuid, "cpgrid_property", expected_cpgrid_property, sumo)


def test_submodules_dict():
    """Test generation of submodule list"""
    submods = _define_submodules()
    assert isinstance(submods, dict)
    for submod_name, submod_dict in submods.items():
        assert isinstance(submod_name, str)
        assert "/" not in submod_name, (
            f"Left part of folder path for {submod_name}"
        )
        assert isinstance(submod_dict, dict), f"{submod_name} has no subdict"
        assert "options" in submod_dict, (
            f"{submod_name} does not have any options"
        )

        assert isinstance(submod_dict["options"], tuple), (
            f"options for {submod_name} not tuple"
        )


@pytest.mark.parametrize(
    "submod",
    [name for name in SUBMODULES if name != "wellcompletiondata"],
)
# Skipping wellcompletion data, since this requires zonemap
def test_get_table(submod):
    """Test fetching of dataframe"""
    frame = tables.get_table(str(REEK_DATA_FILE), submod, arrow=False)
    assert isinstance(frame, pd.DataFrame), (
        "get_table with arrow=False should return dataframe,"
        f" but returned {type(frame)}"
    )
    frame = tables.get_table(str(REEK_DATA_FILE), submod, arrow=True)
    assert isinstance(frame, pa.Table), (
        "get_table with arrow=True should return pa.Table,"
        f" but returned {type(frame)}"
    )
    if submod == "summary":
        assert frame.schema.field("FOPT").metadata is not None, (
            "Metdata not carried across for summary"
        )


def test_convert_to_arrow():
    """Test function convert_to_arrow"""
    dframe = pd.DataFrame(
        {
            "DATE": ["2020-01-01", "1984-12-06", "1972-07-16"],
            "NUM": [1, 2, 4],
            "string": ["A", "BE", "SEE"],
        }
    )
    dframe["DATE"] = dframe["DATE"].astype("datetime64[ms]")
    table = convert_to_arrow(dframe)
    assert isinstance(table, pa.Table), "Did not convert to table"


@pytest.mark.parametrize("real,nrdfiles", [(REEK_REAL0, 2), (REEK_REAL1, 5)])
def test_find_datafiles_reek(real, nrdfiles):
    os.chdir(real)
    datafiles = find_datafiles(None)
    expected_tools = ["eclipse", "opm", "ix", "pflotran"]
    assert len(datafiles) == nrdfiles, (
        f"Expected {nrdfiles} datafiles but found {len(datafiles)}"
    )
    for found_path in datafiles:
        parent = found_path.parent.parent.name
        assert parent in expected_tools, f"|{parent}| not in {expected_tools}"
        correct_suff = ".DATA"
        if parent == "ix":
            correct_suff = ".afi"
        if parent == "pflotran":
            correct_suff = ".in"
        assert found_path.suffix == correct_suff


def test_filter_to_first_date():
    fipreports_df = pd.read_parquet(DROGON_FIPREPORT)
    df = _filter_to_first_date(fipreports_df)
    first_date = date(2018, 1, 1)
    assert fipreports_df["DATE"].min() == first_date
    # Check only one date in dataframe
    assert (df["DATE"] == first_date).all()
    assert (df["DATATYPE"] == "ORIGINALLY IN PLACE").all()
    assert not df.duplicated(subset="REGION").any()
    assert not df.duplicated().any()


def test_get_fipreport_sr_format():
    input_df = pd.DataFrame(
        [
            {
                "DATE": datetime.date(2018, 7, 1),
                "REGION": 4,
                "STOIIP_OIL": 204742.0,
                "ASSOCIATEDOIL_GAS": 78065.0,
                "STOIIP_TOTAL": 282807.0,
                "GIIP_GAS": 509378400.0,
                "ASSOCIATEDGAS_OIL": 40105656.0,
                "GIIP_TOTAL": 549484056.0,
                "HCPV_OIL": 333401.0,
                "HCPV_GAS": 2193568.0,
                "DATATYPE": "ORIGINALLY IN PLACE",
                "FIPNAME": "FIPNUM",
                "TO_REGION": None,
                "WIIP_TOTAL": 100.0,
            }
        ]
    )

    dframe = _get_fipreport_sr_format(input_df)

    expected_dframe = pd.DataFrame(
        [
            {
                "DATE": datetime.date(2018, 7, 1),
                "FLUID": "gas",
                "FIPNUM": 4,
                "STOIIP": 0.0,
                "GIIP": 509378400.0,
                "ASSOCIATEDGAS": 0.0,
                "ASSOCIATEDOIL": 78065.0,
                "HCPV": 2193568.0,
            },
            {
                "DATE": datetime.date(2018, 7, 1),
                "FLUID": "oil",
                "FIPNUM": 4,
                "STOIIP": 204742.0,
                "GIIP": 0.0,
                "ASSOCIATEDGAS": 40105656.0,
                "ASSOCIATEDOIL": 0.0,
                "HCPV": 333401.0,
            },
        ]
    )

    pd.testing.assert_frame_equal(dframe, expected_dframe)


def test_get_fipreport_sr_format_dropna_cols():
    input_df = pd.DataFrame(
        [
            {
                "DATE": datetime.date(2018, 7, 1),
                "REGION": 4,
                "STOIIP_OIL": 204742.0,
                "ASSOCIATEDOIL_GAS": 78065.0,
                "STOIIP_TOTAL": 282807.0,
                "GIIP_GAS": 509378400.0,
                "ASSOCIATEDGAS_OIL": 40105656.0,
                "GIIP_TOTAL": 549484056.0,
                "HCPV_OIL": np.nan,
                "HCPV_GAS": np.nan,
                "DATATYPE": "ORIGINALLY IN PLACE",
                "FIPNAME": "FIPNUM",
                "TO_REGION": None,
                "WIIP_TOTAL": 100.0,
            }
        ]
    )

    dframe = _get_fipreport_sr_format(input_df)

    expected_dframe = pd.DataFrame(
        [
            {
                "DATE": datetime.date(2018, 7, 1),
                "FLUID": "gas",
                "FIPNUM": 4,
                "STOIIP": 0.0,
                "GIIP": 509378400.0,
                "ASSOCIATEDGAS": 0.0,
                "ASSOCIATEDOIL": 78065.0,
            },
            {
                "DATE": datetime.date(2018, 7, 1),
                "FLUID": "oil",
                "FIPNUM": 4,
                "STOIIP": 204742.0,
                "GIIP": 0.0,
                "ASSOCIATEDGAS": 40105656.0,
                "ASSOCIATEDOIL": 0.0,
            },
        ]
    )

    pd.testing.assert_frame_equal(dframe, expected_dframe)


def test_extract_simulator_inplace_raises_on_empty_fipreports() -> None:
    """Test that extract_simulator_inplace raises ValueError on empty FIP reports."""
    with (
        patch(
            "fmu.sumo.sim2sumo.inplace_volumes.res2df.fipreports.df",
            return_value=pd.DataFrame(),
        ),
        pytest.raises(ValueError, match="No FIP reports found"),
    ):
        extract_simulator_inplace("dummy.DATA")


def test_upload_is_skipped_on_empty_fipreports(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that upload_tables_from_simulation_run skips inplace_volumes when empty."""
    with (
        caplog.at_level(logging.WARNING),
        patch(
            "fmu.sumo.sim2sumo.inplace_volumes.res2df.fipreports.df",
            return_value=pd.DataFrame(),
        ) as mock_fipreports,
        patch(
            "fmu.sumo.sim2sumo.tables.convert_table_2_sumo_file",
        ) as mock_convert,
    ):
        tables.upload_tables_from_simulation_run(
            Path("dummy.DATA"),
            {"inplace_volumes": {"arrow": True}},
            config=Mock(),
            dispatcher=Mock(),
        )

    assert mock_fipreports.call_count == 1

    assert "Table with datatype inplace_volumes" in caplog.text
    assert "returned None and will not be uploaded to Sumo" in caplog.text

    # the convert to sumo file function was skipped
    assert mock_convert.call_count == 0


def test_create_upload_nnc_flows_tables(scratch_files, token, sumo):
    # Note that the config and datafile path (scratch_files[1]) are dummy
    # input used to satisfy the input requirements of the tested function
    # Note that the test data contains only FLOWATN+ and FLRWATN+
    config = Sim2SumoConfig.from_global_variables(scratch_files[2])
    disp = Dispatcher(scratch_files[1], "dev", token=token)

    df_sc_all, df_rc_all = create_upload_nnc_flows_tables(scratch_files[1],
                                                          config,
                                                          disp,
                                                          str(DROGON_NNC_FLOWS_UNRST))


    assert df_sc_all.shape == (6841, 2)
    assert df_rc_all.shape == (6841, 2)
    assert len({'DATE', 'FLOWATN+'}^set(df_sc_all.columns)) == 0
    assert len({'DATE', 'FLRWATN+'}^set(df_rc_all.columns)) == 0

    expected_results = 2  # two tables: one for standard conditions, and one for reservoir conditions
    uuid = disp.parentid
    disp.finish()
    check_sumo(uuid, "table", expected_results, sumo)