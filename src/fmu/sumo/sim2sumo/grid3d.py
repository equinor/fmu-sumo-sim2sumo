#!/usr/bin/env python
"""Upload grid3d data from reservoir simulators to Sumo

Does three things:
1. Extracts data from simulator to roff files
2. Adds the required metadata while exporting to disc
3. Uploads to Sumo
"""

import logging  # noqa: I001
import os
import re
from datetime import datetime
from io import BytesIO
from pathlib import Path
from typing import Any
import pandas as pd
import pyarrow as pa
import numpy as np
from resdata.grid import Grid
from resdata.resfile import ResdataRestartFile
from resdata.resfile import ResdataFile
import xtgeo
from xtgeo import GridProperty, grid_from_file
from xtgeo.grid3d import _gridprop_import_eclrun as eclrun
from xtgeo.io._file import FileWrapper
from datetime import datetime

from fmu.dataio import ExportData
from fmu.sumo.uploader._fileonjob import FileOnJob

from ._units import get_all_properties_units, get_datafile_unit_system
from .common import find_datefield, give_name, yaml_load
from .config import Sim2SumoConfig


def xtgeo_2_bytestring(obj):
    """Convert xtgeo object to bytestring

    Args:
        obj (xtgeo object): the object to convert

    Returns:
        bytestring: bytes
    """
    if obj is None:
        return obj
    sink = BytesIO()
    obj.to_file(sink)
    sink.seek(0)
    bytestring = sink.getbuffer().tobytes()

    return bytestring


# Almost equal to tables.py::generate_table_meta,
# difference in name and tagname
def generate_grid3d_meta(
    datafile: str | Path, obj: xtgeo.Grid, config: Sim2SumoConfig
) -> dict[str, Any]:
    """Generate metadata for an xtgeo grid object.

    Args:
        datafile: path to datafile
        obj: xtgeo grid object
        config: sim2sumo configuration

    Returns:
        Metadata dict for *obj*.
    """
    tagname = give_name(datafile)
    exp_args: dict[str, Any] = {
        "config": config.global_config,
        "name": give_name(datafile),
        "tagname": tagname,
        "content": "depth",
    }

    # Future: refactor to be "diskless"
    #   i.e. use exd.generate_metadata() instead of exd.export()
    #       metadata = exd.generate_metadata(obj)
    #   Currently have to write to disk because GridProperty expects
    #   the grid to exist on disk when linking geometry
    exd = ExportData(**exp_args)
    outfile = exd.export(obj)

    outfile_path = Path(outfile)
    metadata_path = outfile_path.parent / f".{outfile_path.name}.yml"

    metadata = yaml_load(metadata_path)

    assert isinstance(metadata, dict), (
        f"meta should be dict, but is {type(metadata)}"
    )

    return metadata


def generate_gridproperty_meta(
    datafile: str | Path,
    obj: xtgeo.GridProperty,
    property_units: dict[str, str | None],
    config: Sim2SumoConfig,
    geogrid: str | Path,
) -> dict[str, Any]:
    """Generate metadata for an xtgeo grid property.

    Args:
        datafile: path to datafile
        obj: xtgeo GridProperty object
        property_units: property-to-unit mapping
        config: sim2sumo configuration
        geogrid: path to the grid to link as geometry

    Returns:
        Metadata dict for *obj*.
    """
    tagname = give_name(datafile)
    exp_args: dict[str, Any] = {
        "config": config.global_config,
        "tagname": tagname,
        "content": "property",
        "content_metadata": {"is_discrete": False},
        "geometry": geogrid,
    }

    datefield = find_datefield(obj.name)
    if datefield is not None:
        exp_args["timedata"] = [[datefield]]

    # Time metadata is extracted from the original object name,
    # which has the format "PROPERTY-DATE".
    # The name has to be santised after find_datafield().
    exp_args["name"] = sanitise_gridprop_name(obj.name)
    exp_args["unit"] = property_units.get(exp_args["name"])

    exd = ExportData(**exp_args)

    metadata = exd.generate_metadata(obj)
    assert isinstance(metadata, dict), (
        f"meta should be dict, but is {type(metadata)}"
    )

    return metadata


def sanitise_gridprop_name(name: str) -> str:
    """
    Removes date suffix "_YYYYMMDD" from the names of dynamic ("restart") grid
    properties. If the name of a static ("init") property is passed, the name
    is returned unchanged.

    >>> sanitise_gridprop_name("PERMX")
    "PERMX"

    >>> sanitise_gridprop_name("SWAT_20191001")
    "SWAT"

    Args:
        name (str): name of an xtgeo grid property object

    Returns:
        str: name minus the date (if there was one)
    """

    clean_name = re.sub(r"_\d{8}", "", name)

    return clean_name


def convert_xtgeo_to_sumo_file(obj, metadata):
    """Convert xtgeo object to SumoFile

    Args:
        obj (Xtgeo object): The object to prepare for upload
        metadata (dict): dictionary with metadata

    Returns:
        SumoFile: Object containing xtgeo object as bytestring
                    and metadata as dictionary
    """
    if obj is None:
        return obj

    bytestring = xtgeo_2_bytestring(obj)

    sumo_file = FileOnJob(bytestring, metadata)
    sumo_file.path = metadata["file"]["relative_path"]
    sumo_file.metadata_path = ""
    sumo_file.size = len(sumo_file.byte_string)

    return sumo_file


def _get_all_restart_properties(restart_path, xtgeoegrid) -> list:
    """
    Get all restart properties in restart file.

    Args:
        restart_path (str): path to restart file
        xtgeoegrid (xtgeo.Grid): the grid to unpack the properties to

    Returns:
        list: all restart properties in restart file
    """
    # Get all restart properties names from the restart file. Have to load one timestep
    # first to get a list of properties. Getting properties from last timestep
    # as some restart properties are missing when taking the first timestep.
    props_all = list(
        eclrun.find_gridprops_from_restart_file(
            restart_path, "all", "last", xtgeoegrid
        )
    )
    prop_names_all = [prop["name"] for prop in props_all]
    # SOIL property is not a "real" property. It is calculated from 1 - SWAT - SGAS.
    # xtgeo will calculate SOIL if it is requested.
    prop_names_all.append("SOIL")

    return prop_names_all


def get_restart_properties(restart_path, xtgeoegrid, datafileconfig) -> list:
    """
    Get properties in restart file based on user config.

    Args:
        restart_path (str): path to restart file
        xtgeoegrid (xtgeo.Grid): the grid to unpack the properties to
        datafileconfig (list[dict]): the datafiles defining the runs

    Returns:
        list: restart properties to be uploaded
    """
    # Get list of restart properties to be uploaded
    prop_names_all = _get_all_restart_properties(restart_path, xtgeoegrid)

    if "ALL" in datafileconfig["grid"]["rstprops"]:
        prop_names = prop_names_all
    else:
        prop_names = datafileconfig["grid"]["rstprops"]

    return prop_names


def upload_init(
    init_path: str,
    xtgeoegrid: Any,
    property_units: dict[str, str | None],
    config: Sim2SumoConfig,
    dispatcher: Any,
    geometry_path: str | Path,
) -> None:
    """Upload properties from init file

    Args:
        init_path (str): path to init file
        xtgeoegrid (xtgeo.Grid): The grid to upack the properties to
        config (dict): the fmuconfig file with metadata and sim2sumoconfig
    Returns:
        int: number of objects to export
    """
    logger = logging.getLogger(__name__ + ".upload_init")
    unwanted = ["ENDNUM", "DX", "DY", "DZ", "TOPS"]
    init_props = list(
        eclrun.find_gridprop_from_init_file(init_path, "all", xtgeoegrid)
    )
    for init_prop in init_props:
        if init_prop["name"] in unwanted:
            logger.warning("%s will not be exported", init_prop["name"])
            continue
        xtgeo_prop = make_xtgeo_prop(xtgeoegrid, init_prop)
        if xtgeo_prop is None:
            logger.warning("%s will not be uploaded", init_prop["name"])
            continue
        prop_metadata = generate_gridproperty_meta(
            init_path, xtgeo_prop, property_units, config, geometry_path
        )
        sumo_file = convert_xtgeo_to_sumo_file(xtgeo_prop, prop_metadata)
        if sumo_file is None:
            logger.warning(
                "Property with name %s extracted from %s returned nothing",
                init_prop["name"],
                init_path,
            )
            continue
        dispatcher.add(sumo_file)


def create_nnc_flows_tables(datafile, config, dispatcher, restart_path) -> None:
    # TODO check against NNC length?

    from .tables import convert_table_2_sumo_file

    rst = ResdataFile(restart_path)

    # One table per group and timestep

    sc_kw_list = ["FLOOILN+", "FLOWATN+", "FLOGASN+"]
    rc_kw_list = ["FLROILN+", "FLRWATN+", "FLRGASN+"]

    # Access each ResdataFileView, which is essentially a list
    # of each ResdataKW
    for date, rdkw in [
        (d, rst.block_view2("STARTSOL", "ENDSOL", i))
        for i, d in enumerate(rst.dates)
    ]:
        _data_sc = {}
        _data_rc = {}

        for kw in rdkw:
            # Standard condition NNC flows
            if kw.name in sc_kw_list:
                if len(_data_sc) == 0:
                    _data_sc["DATE"] = date.date()
                _data_sc[kw.name] = kw.numpy_view()

            # Reservoir condition NNC flows
            elif kw.name in rc_kw_list:
                if len(_data_rc) == 0:
                    _data_rc["DATE"] = date.date()
                _data_rc[kw.name] = kw.numpy_view()

        # For each date, create dataframes
        df_sc = pd.DataFrame(columns=["DATE"].extend(sc_kw_list))
        df_rc = pd.DataFrame(columns=["DATE"].extend(rc_kw_list))

        if len(_data_sc) > 0:
            df_sc = pd.concat((df_sc, pd.DataFrame(data=_data_sc)))
            print("appending to df_sc")

        if len(_data_rc) > 0:
            df_rc = pd.concat((df_rc, pd.DataFrame(data=_data_rc)))
            print("appending to df_rc")

        # TODO do the upload here before moving to the next date !
        # TODO move these functions out to their own module

        df_sc = convert_table_to_arrow(df_sc)
        df_rc = convert_table_to_arrow(df_rc)

        print("%"*25)
        print("uploading files")
        sumo_files_sc = convert_table_2_sumo_file(
            datafile, df_sc, "nnc-flows-sc", config, date
        )
        for file in sumo_files_sc:
            dispatcher.add(file)

        sumo_files_rc = convert_table_2_sumo_file(
            datafile, df_rc, "nnc-flows-rc", config, date
        )
        for file in sumo_files_rc:
            dispatcher.add(file)


def convert_table_to_arrow(table: pd.DataFrame) -> pa.Table:
    logger = logging.getLogger(__file__ + ".get_table")

    from .tables import convert_to_arrow

    try:
        table = convert_to_arrow(table)
    except pa.lib.ArrowInvalid:
        logger.warning(
            "Arrow invalid, cannot convert to arrow, keeping pandas format."
        )
    except TypeError:
        logger.warning("Type error, cannot convert to arrow.")

    return table


# def upload_nnc_flows_tables(datafile, config, dispatcher, restart_path):

#     from .tables import convert_table_2_sumo_file

#     print("uploading nnc tables")

#     df_sc, df_rc = create_nnc_flows_tables(restart_path)

#     df_sc = convert_table_to_arrow(df_sc)
#     df_rc = convert_table_to_arrow(df_rc)

#     sumo_files = convert_table_2_sumo_file(
#         datafile, df_sc, "nnc-flows-sc", config
#     )
#     for file in sumo_files:
#         dispatcher.add(file)

#     sumo_files = convert_table_2_sumo_file(
#         datafile, df_rc, "nnc-flows-rc", config
#     )
#     for file in sumo_files:
#         dispatcher.add(file)


def upload_restart(
    restart_path: str,
    xtgeoegrid: Any,
    property_units: dict[str, str | None],
    time_steps: list[str],
    config: Sim2SumoConfig,
    datafile: Path,
    dispatcher: Any,
    geometry_path: str | Path,
) -> None:
    """Export properties from restart file

    Args:
        restart_path (str): path to restart file
        xtgeoegrid (xtgeo.Grid): the grid to unpack the properties to
        time_steps (list): the timesteps to use
        config (dict): the fmuconfig file with metadata and sim2sumoconfig
    Returns:
        int: number of objects to export
    """
    logger = logging.getLogger(__name__ + ".upload_restart")

    prop_names = get_restart_properties(
        restart_path, xtgeoegrid, config.sim2sumo[datafile]
    )

    # TODO find better way of triggering this
    # NOTE could add nnc-flows argument to config
    # FLO... or FLR...
    for name in prop_names:
        if name.startswith(("FLO", "FLR")):
            create_nnc_flows_tables(datafile, config, dispatcher, restart_path)
            break  # once one keyword has been found, we know the nnc flows data exists

    for prop_name in prop_names:
        for time_step in time_steps:
            try:
                restart_prop = eclrun.import_gridprop_from_restart(
                    FileWrapper(restart_path), prop_name, xtgeoegrid, time_step
                )
            except ValueError:
                logger.warning("Cannot find %s", prop_name)
                continue

            xtgeo_prop = make_xtgeo_prop(xtgeoegrid, restart_prop)
            if xtgeo_prop is not None:
                prop_metadata = generate_gridproperty_meta(
                    restart_path,
                    xtgeo_prop,
                    property_units,
                    config,
                    geometry_path,
                )

                sumo_file = convert_xtgeo_to_sumo_file(
                    xtgeo_prop, prop_metadata
                )
                if sumo_file is None:
                    logger.warning(
                        "Property %s extracted from %s returned nothing",
                        prop_name,
                        restart_path,
                    )
                    continue
                dispatcher.add(sumo_file)


def upload_simulation_runs(config: Sim2SumoConfig, dispatcher: Any) -> None:
    """Upload 3d grid and parameters for set of simulation runs

    Args:
        config (dict): the fmuconfig file with metadata and sim2sumoconfig
        dispatcher (sim2sumo.common.Dispatcher)
    """
    for datafile in config.sim2sumo:
        if "grid" not in config.sim2sumo[datafile]:
            continue
        upload_simulation_run(datafile, config, dispatcher)


def upload_simulation_run(
    datafile: Path, config: Sim2SumoConfig, dispatcher: Any
) -> None:
    """Export 3d grid properties from simulation run

    Args:
        datafile (str): path to datafile
        config (dict): the fmuconfig file with metadata and sim2sumoconfig
    """
    datafile_path = Path(datafile).resolve()
    init_path = str(datafile_path.with_suffix(".INIT"))
    restart_path = str(datafile_path.with_suffix(".UNRST"))
    grid_path = str(datafile_path.with_suffix(".EGRID"))
    egrid = Grid(grid_path)
    xtgeoegrid = grid_from_file(grid_path)
    grid_metadata = generate_grid3d_meta(restart_path, xtgeoegrid, config)

    exported_grid_path = Path(grid_metadata["file"]["absolute_path"])

    sumo_file = convert_xtgeo_to_sumo_file(xtgeoegrid, grid_metadata)
    dispatcher.add(sumo_file)
    time_steps = get_timesteps(restart_path, egrid)

    unit_system = get_datafile_unit_system(datafile)
    property_units = get_all_properties_units(unit_system)

    upload_init(
        init_path,
        xtgeoegrid,
        property_units,
        config,
        dispatcher,
        exported_grid_path,
    )
    upload_restart(
        restart_path,
        xtgeoegrid,
        property_units,
        time_steps,
        config,
        datafile,
        dispatcher,
        exported_grid_path,
    )

    if os.path.exists(exported_grid_path):
        os.remove(exported_grid_path)
    metadata_path = (
        exported_grid_path.parent / f".{exported_grid_path.name}.yml"
    )
    if os.path.exists(metadata_path):
        os.remove(metadata_path)


def get_timesteps(restart_path, egrid):
    """Get all available timesteps in restart file

    Args:
        restart_path (str): path to restart file
        egrid (resdata.EGRID): grid connected to restart file

    Returns:
        list: list of dates
    """
    restart = ResdataRestartFile(egrid, restart_path)

    dates = []
    for date in restart.time_list():
        date_str = datetime.strftime(date[1], "%Y-%m-%d")
        dates.append(date_str)
    return dates


def make_xtgeo_prop(xtgeoegrid, prop_dict):
    """Build an xtgeo property from xtgeo record

    Args:
        xtgeoegrid (xtgeo.Grid): the grid to connect property to
        prop_dict (dict): xtgeo record

    Returns:
        xtgeo.GridProperty: the extracted results
    """
    prop_name = prop_dict["name"]
    values = prop_dict["values"]
    # TODO: Why do we skip single value properties?
    single_value = np.unique(values).size == 1
    if single_value:
        # prop_name has only one value. Will not return single value property."
        return None

    xtgeo_prop = GridProperty(xtgeoegrid, name=prop_name)
    xtgeo_prop.values = values
    return xtgeo_prop
