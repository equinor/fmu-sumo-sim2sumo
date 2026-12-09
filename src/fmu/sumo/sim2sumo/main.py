"""Control all upload done by sim2sumo"""

import argparse
import logging
import sys
from os import environ
from pathlib import Path

from .common import Dispatcher
from .config import Sim2SumoConfig
from .grid3d import upload_simulation_runs
from .maps import upload_maps
from .tables import upload_tables


def parse_args() -> argparse.Namespace:
    """Parse arguments for command line tool

    Returns:
        argparse.NameSpace: the arguments parsed
    """
    parser = argparse.ArgumentParser(
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        description="Parsing input to control export of simulator data",
    )

    parser.add_argument(
        "--config_path",
        type=str,
        help="config that controls the export",
        default="fmuconfig/output/global_variables.yml",
    )
    parser.add_argument(
        "--env",
        type=str,
        help="The '--env' argument is ignored. Sumo environment must be set as an environment variable SUMO_ENV",
        default="prod",
    )
    parser.add_argument("--d", help="Activate debug mode", action="store_true")
    args = parser.parse_args()
    if args.d:
        logging.basicConfig(
            level="DEBUG", format="%(name)s - %(levelname)s - %(message)s"
        )
    return args


# e.g. _ERT_RUNPATH = ../realization-0/iter-0
# e.g. _ERT_EXPERIMENT_ID = <uuid>
# e.g. _ERT_SIMULATION_MODE = ensemble_experiment
# fmu-dataio needs these when creating metadata
REQUIRED_ENV_VARS = [
    "_ERT_EXPERIMENT_ID",
    "_ERT_RUNPATH",
    "_ERT_SIMULATION_MODE",
]


def main():
    """Main function to be called"""
    logger = logging.getLogger(__file__ + ".main")

    missing = [v for v in REQUIRED_ENV_VARS if v not in environ]
    if missing:
        print(
            "Required ERT environment variables not found:"
            f"{', '.join(missing)}.\n"
            "This can happen if sim2sumo was called outside the ERT context.\n"
            "Stopping."
        )
        sys.exit()

    args = parse_args()
    config_path = Path(args.config_path)

    try:
        config = Sim2SumoConfig.from_global_variables(config_path)
        if not config.sim2sumo:
            raise Exception("Found no files to upload")  # noqa: TRY002
    except Exception as e:
        logger.error("Failed to create config: %s", e)
        return

    # Init of dispatcher needs one datafile to locate case uuid
    one_datafile = next(iter(config.sim2sumo))
    env = environ.get("SUMO_ENV", "prod")
    try:
        dispatcher = Dispatcher(one_datafile, env)
    except Exception as e:
        logger.error("Failed to create dispatcher: %s", e)
        return

    # Extract tables
    upload_tables(config, dispatcher)

    # Extract 3dgrid(s) with properties
    upload_simulation_runs(config, dispatcher)

    # Compute maps from simulation results
    upload_maps(config, dispatcher)

    dispatcher.finish()


if __name__ == "__main__":
    main()
