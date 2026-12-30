import logging
from pathlib import Path

import pandas as pd
import pyarrow as pa
from resdata.resfile import ResdataFile

from .common import Dispatcher
from .tables import convert_table_2_sumo_file, convert_to_arrow


def _convert_table_to_arrow(table: pd.DataFrame) -> pa.Table:
    logger = logging.getLogger(__file__ + ".get_table")

    try:
        table = convert_to_arrow(table)
    except pa.lib.ArrowInvalid:
        logger.warning(
            "Arrow invalid, cannot convert to arrow, keeping pandas format."
        )
    except TypeError:
        logger.warning("Type error, cannot convert to arrow.")

    return table


def create_upload_nnc_flows_tables(
    datafile: Path | str,
    config: dict,
    dispatcher: Dispatcher,
    restart_path: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Upload NNC flows data from restart file.

    Args:
        datafile (Path | str): path to datafile
        config (dict): the fmuconfig file with metadata and sim2sumoconfig
        dispatcher (Dispatcher): controls connection & upload to Sumo
        restart_path (str): path to restart file

    Returns:
        tuple[pd.DataFrame, pd.DataFrame]: combined NNC flows tables. For testing purposes only
    """

    rst = ResdataFile(restart_path)

    sc_kw_list = ["FLOOILN+", "FLOWATN+", "FLOGASN+"]
    rc_kw_list = ["FLROILN+", "FLRWATN+", "FLRGASN+"]

    # One dataframe per "group"
    # Not uploaded, but returned from function for testing.
    df_sc_all = pd.DataFrame(columns=["DATE"].extend(sc_kw_list))
    df_rc_all = pd.DataFrame(columns=["DATE"].extend(rc_kw_list))

    # Access each ResdataFileView, which is essentially a list
    # of each ResdataKW

    # TODO alternative to STARTSOL and ENDSOL?
    for date, rdkw in [
        (d, rst.block_view2("STARTSOL", "ENDSOL", i))
        for i, d in enumerate(rst.dates)
    ]:
        _data_sc = {}
        _data_rc = {}

        for kw in rdkw:
            # If keyword exists in the simulation model output,
            # extact the data and add it to the relevant dictionary.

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
        df_sc = pd.DataFrame(data=_data_sc)
        df_rc = pd.DataFrame(data=_data_rc)

        # Add dataframe for this date to combined dataframe
        df_sc_all = pd.concat((df_sc_all, df_sc))
        df_rc_all = pd.concat((df_rc_all, df_rc))

        # Convert tables to arrow and upload
        table_sc = _convert_table_to_arrow(df_sc)
        table_rc = _convert_table_to_arrow(df_rc)

        sumo_files_sc = convert_table_2_sumo_file(
            datafile, table_sc, "nnc-flows-sc", config, date
        )
        for file in sumo_files_sc:
            dispatcher.add(file)

        sumo_files_rc = convert_table_2_sumo_file(
            datafile, table_rc, "nnc-flows-rc", config, date
        )
        for file in sumo_files_rc:
            dispatcher.add(file)

    return df_sc_all, df_rc_all
