"""Upload tabular data from reservoir simulators to sumo

Does three things:
1. Extracts data from simulator to arrow files
2. Adds the required metadata while exporting to disc
3. Uploads to Sumo
"""

import base64
import contextlib
import hashlib
import logging
import sys
from copy import deepcopy
from itertools import islice
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import res2df
from fmu.dataio import ExportData
from fmu.dataio._metadata import generate_metadata
from fmu.datamodels.fmu_results.standard_result import AnyStandardResult
from fmu.datamodels.standard_results.enums import (
    SimulatorTables,
    StandardResultName,
)
from fmu.sumo.uploader._fileonjob import FileOnJob

from ._special_treatments import (
    SUBMOD_DICT,
    convert_to_arrow,
    delete_unwanted_rft_files,
)
from .common import find_datefield, give_name
from .config import Sim2SumoConfig
from .inplace_volumes import extract_simulator_inplace
from .version import version

# map of res2df modules to fmu.datamodels content
SUBMOD_CONTENT = {
    "summary": "simulationtimeseries",
    "satfunc": "relperm",
    "vfp": "lift_curves",
    "rft": "rft",
    "pvt": "pvt",
    "trans": "transmissibilities",
    "gruptree": "production_network",
    "wellcompletiondata": "well_completions",
    "inplace_volumes": "volumes",
}

if sys.version_info >= (3, 12):
    from itertools import batched
else:
    try:
        from more_itertools import batched
    except ImportError:

        def batched(iterable, chunk_size):
            iterator = iter(iterable)
            while chunk := tuple(islice(iterator, chunk_size)):
                yield chunk


def _get_standard_result_name(content: str) -> StandardResultName | None:
    """Get the standard result name for a given content."""
    with contextlib.suppress(ValueError):
        return StandardResultName(
            "simulator_inplace_volumes" if content == "volumes" else content
        )
    return None


def _get_classification_for_standard_result(
    standard_result_name: StandardResultName,
) -> str:
    """Get the classification for a given standard result."""
    if standard_result_name == StandardResultName.simulator_inplace_volumes:
        return "restricted"
    return "internal"


def _get_table_index_for_standard_result(
    standard_result_name: StandardResultName,
) -> list[str]:
    """Get the table index columns for a given standard result."""
    if standard_result_name == StandardResultName.simulator_inplace_volumes:
        return SimulatorTables.SimulatorInplaceVolumesColumns.index_columns()
    if standard_result_name == StandardResultName.lift_curves:
        return SimulatorTables.LiftCurvesColumns.index_columns()
    if standard_result_name == StandardResultName.well_completions:
        return SimulatorTables.WellCompletionsColumns.index_columns()
    if standard_result_name == StandardResultName.production_network:
        return SimulatorTables.ProductionNetworkColumns.index_columns()
    if standard_result_name == StandardResultName.rft:
        return SimulatorTables.RftColumns.index_columns()
    if standard_result_name == StandardResultName.pvt:
        return SimulatorTables.PvtColumns.index_columns()
    if standard_result_name == StandardResultName.transmissibilities:
        return SimulatorTables.TransmissibilitiesColumns.index_columns()
    if standard_result_name == StandardResultName.relperm:
        return SimulatorTables.RelpermColumns.index_columns()
    if standard_result_name == StandardResultName.simulationtimeseries:
        return SimulatorTables.SimulationTimeseriesColumns.index_columns()
    raise ValueError(f"Unsupported standard result: {standard_result_name}")


def _get_available_table_index(
    standard_result_name: StandardResultName, table: pa.Table
) -> list[str]:
    """Get the table index columns for a standard result that are present in the table.

    All index columns are expected to exist, but missing ones are dropped as a
    precaution to avoid errors in fmu-dataio.
    """
    standard_table_index = _get_table_index_for_standard_result(
        standard_result_name
    )
    return [col for col in standard_table_index if col in table.column_names]


def table_2_bytestring(table):
    """Convert pa.table to bytestring

    Args:
        table (pa.table): the table to convert

    Returns:
        bytes: table as bytestring
    """
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    bytestring = sink.getvalue().to_pybytes()
    return bytestring


def generate_table_meta(
    datafile: str | Path,
    table: pa.Table,
    tagname: str,
    config: Sim2SumoConfig,
) -> dict[str, Any]:
    """Generate metadata for a table object.

    Args:
        datafile: path to the simulator datafile
        table: the table to generate metadata for
        tagname: submodule tag
        config: sim2sumo configuration

    Returns:
        Metadata dict for *obj*.
    """
    content = SUBMOD_CONTENT.get(tagname, "property")

    name = give_name(datafile)

    standard_result_name = _get_standard_result_name(content)

    exp_args: dict[str, Any] = {
        "config": config.global_config,
        "name": name,
        "tagname": tagname,
        "content": content,
    }

    if standard_result_name is not None:
        exp_args["classification"] = _get_classification_for_standard_result(
            standard_result_name
        )
        exp_args["table_index"] = _get_available_table_index(
            standard_result_name, table
        )

    datefield = find_datefield(tagname)
    if datefield is not None:
        exp_args["timedata"] = [[datefield]]

    export_config = ExportData(**exp_args)._export_config
    export_config = export_config.with_tracklog_source(
        "fmu-sumo-sim2sumo", version
    )
    if standard_result_name is not None:
        standard_result = AnyStandardResult(name=standard_result_name)
        export_config = export_config.with_standard_result(standard_result)

    return generate_metadata(export_config, table)


def convert_table_2_sumo_file(
    datafile: str | Path,
    obj: pa.Table | pd.DataFrame | None,
    tagname: str,
    config: Sim2SumoConfig,
) -> list[FileOnJob] | None:
    """Convert table to Sumo File ready for shipping to sumo.

    If the table is a summary table and has a defined table_index
    we also return the table in chunks of 500 columns with
    ``_sumo.hidden`` set to True.

    Args:
      datafile: path to datafile connected to extracted object
      obj: the table to prepare for upload
      tagname: what submodule the table is extracted from
      config: sim2sumo configuration

    Returns:
      List of SumoFile objects, or *None* when *obj* is None.
    """
    if obj is None:
        return obj

    metadata = generate_table_meta(datafile, obj, tagname, config)

    files = []
    chunk_size = 500
    columns = metadata["data"]["spec"]["columns"]
    table_index = metadata["data"]["table_index"]
    tagname = metadata["data"]["tagname"]

    if table_index and tagname == "summary":
        cols = [c for c in columns if c not in table_index]
        chunks = batched(cols, chunk_size - len(table_index))
        for idx, chunk in enumerate(chunks):
            chunk_columns = table_index + list(chunk)
            table = obj.select(chunk_columns)
            chunk_meta = deepcopy(metadata)
            bytestring = table_2_bytestring(table)

            md5_hex = hashlib.md5(bytestring).hexdigest()
            md5_b64 = base64.b64encode(bytes.fromhex(md5_hex)).decode()
            chunk_meta["data"]["spec"]["columns"] = table.column_names
            chunk_meta["data"]["spec"]["num_columns"] = table.num_columns
            chunk_meta["data"]["spec"]["num_rows"] = table.num_rows
            chunk_meta["data"]["spec"]["size"] = (
                table.num_columns * table.num_rows
            )
            chunk_meta["file"]["size_bytes"] = len(bytestring)
            chunk_meta["file"]["checksum_md5"] = md5_hex
            relative_path = metadata["file"]["relative_path"]
            chunk_meta["file"]["relative_path"] = relative_path.replace(
                f"--{tagname}", f"--{tagname}:{idx:03d}"
            )

            sumo_file = FileOnJob(bytestring, chunk_meta)
            sumo_file.path = chunk_meta["file"]["relative_path"]
            sumo_file.metadata_path = ""
            sumo_file.size = len(sumo_file.byte_string)

            file_meta = sumo_file.metadata
            if "_sumo" not in file_meta:
                file_meta["_sumo"] = {}
            _sumo = file_meta["_sumo"]
            _sumo["blob_size"] = len(bytestring)
            _sumo["blob_md5"] = md5_b64
            _sumo["hidden"] = True
            _sumo["fragment"] = idx
            _sumo["sim2sumo"] = version

            files.append(sumo_file)

    bytestring = table_2_bytestring(obj)
    sumo_file = FileOnJob(bytestring, metadata)
    sumo_file.path = metadata["file"]["relative_path"]
    sumo_file.metadata_path = ""
    sumo_file.size = len(sumo_file.byte_string)
    sumo_file.metadata.setdefault("_sumo", {})["sim2sumo"] = version
    files.append(sumo_file)

    return files


def get_table(
    datafile_path: str, submod: str, **kwargs
) -> pa.Table | pd.DataFrame | None:
    """Fetch arrow.table/pd.dataframe from simulator results

    Args:
        datafile_path (str): the path to the simulator datafile
        submod (str): the name of the submodule to extract with
        kwargs (dict): other options

    Returns:
        pd.DataFrame: the extracted data
    """

    logger = logging.getLogger(__file__ + ".get_table")
    arrow = kwargs.get("arrow", True)

    with contextlib.suppress(KeyError):
        del kwargs["arrow"]
    output = None

    try:
        if submod == "inplace_volumes":
            # inplace_volumes is a special case as the data is not uploaded as is
            # from res2df. It requires additional processing
            output = extract_simulator_inplace(datafile_path)
            if arrow:
                try:
                    output = convert_to_arrow(output)
                except pa.lib.ArrowInvalid:
                    logger.warning(
                        "Arrow invalid, cannot convert to arrow, "
                        "keeping pandas format."
                    )
                except TypeError:
                    logger.warning("Type error, cannot convert to arrow.")

        else:
            extract_df = SUBMOD_DICT[submod]["extract"]
            logger.info(
                "Extracting data from %s with func %s for %s",
                datafile_path,
                extract_df.__name__,
                submod,
            )

            output = extract_df(
                res2df.ResdataFiles(datafile_path),
                **kwargs,
            )

            if submod == "rft":
                output = delete_unwanted_rft_files(output)
            if arrow:
                try:
                    convert_func = SUBMOD_DICT[submod]["arrow_convertor"]
                    output = convert_func(output)
                except pa.lib.ArrowInvalid:
                    logger.warning(
                        "Arrow invalid, cannot convert to arrow, "
                        "keeping pandas format, "
                        "(trace %s). \nFalling back to converting with %s",
                        sys.exc_info()[1],
                        convert_to_arrow.__name__,
                    )
                    output = convert_to_arrow(output)
                except TypeError:
                    logger.warning("Type error, cannot convert to arrow.")

    except (TypeError, FileNotFoundError, ValueError):
        logger.warning(
            "Trace: %s, \nNo results produced ",
            sys.exc_info()[1],
        )
    return output


def upload_tables(config: Sim2SumoConfig, dispatcher: Any) -> None:
    """Upload tables to sumo.

    Args:
        config: sim2sumo configuration
        dispatcher: upload dispatcher
    """
    for datafile_path, submod_and_options in config.sim2sumo.items():
        datafile_path = datafile_path.resolve()
        upload_tables_from_simulation_run(
            datafile_path,
            submod_and_options,
            config,
            dispatcher,
        )


def upload_tables_from_simulation_run(
    datafile, submod_and_options, config, dispatcher
):
    """Upload tables from one simulator run to Sumo

    Args:
        datafile (str): the datafile defining the simulation run
        submod_and_options (dict): key=submodule, value=options for submodule
        config (dict): the fmuconfig with metadata and sim2sumoconfig
        dispatcher (sim2sumo.common.Dispatcher)
    """
    logger = logging.getLogger(__name__ + ".upload_tables_from_simulation_run")
    for submod, options in submod_and_options.items():
        if submod in ("grid", "maps"):
            # No tables for grid3d or maps
            continue

        else:
            table = get_table(datafile, submod, **options)

            if table is None:
                logger.warning(
                    f"Table with datatype {submod} from {datafile} returned None "
                    "and will not be uploaded to Sumo."
                )
                continue
            else:
                if len(table) == 0:
                    logger.warning(
                        f"Table with datatype {submod} from {datafile} is empty "
                        "and will not be uploaded to Sumo."
                    )
                    continue

                if isinstance(table, pd.DataFrame):
                    logger.warning(
                        (
                            f"Table with datatype {submod} from {datafile} could not converted to pyarrow format "
                            "and will not be uploaded to Sumo."
                        ),
                    )
                    continue

            sumo_files = convert_table_2_sumo_file(
                datafile, table, submod, config
            )
            for file in sumo_files:
                dispatcher.add(file)
