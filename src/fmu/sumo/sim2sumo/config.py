"""Configuration container and builder for sim2sumo."""

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Self

from fmu.sumo.sim2sumo._special_treatments import (
    DEFAULT_RST_PROPS,
    DEFAULT_SUBMODULES,
    SUBMODULES,
)
from fmu.sumo.sim2sumo.common import (
    find_datafiles,
    validate_sim2sumo_config,
    yaml_load,
)

logger = logging.getLogger(__name__)


@dataclass
class Sim2SumoConfig:
    """Configuration container for sim2sumo.

    Attributes:
        sim2sumo: Per-datafile mapping of submodules to their options.
    """

    sim2sumo: dict[Path, dict[str, dict[str, Any]]] = field(
        default_factory=dict
    )

    @classmethod
    def from_config_path(cls, config_path: Path) -> Self:
        """Build a Sim2SumoConfig from a YAML config path.

        The config path may point to a standalone YAML file or a
        ``global_variables.yml`` file. If the file exists and contains a
        ``sim2sumo`` block, that block is used. If the file does not exist, or
        if the block is missing, default sim2sumo behavior is used.

        Returns:
            A fully resolved :class:`Sim2SumoConfig`.
        """
        if not config_path.is_file():
            logger.warning(
                "Config file %s was not found, will use sim2sumo defaults.",
                config_path,
            )
            return cls(sim2sumo=_build_sim2sumo_config())

        config = yaml_load(config_path)
        sim2sumo = _build_sim2sumo_config(config.get("sim2sumo"))
        return cls(sim2sumo=sim2sumo)


def _build_sim2sumo_config(
    simconfig: dict[str, Any] | None = None,
) -> dict[Path, dict[str, dict[str, Any]]]:
    """Resolve datafiles and build the per-file submodule config mappings.

    Args:
        simconfig: The ``sim2sumo`` section from the raw YAML config.

    Returns:
        Mapping of datafile paths to their submodule config dicts.
    """
    simconfig = simconfig or {}
    validate_sim2sumo_config(simconfig)

    datafile = simconfig.get("datafile")
    datatype = simconfig.get("datatypes")

    if datatype is None:
        default_submods = DEFAULT_SUBMODULES
    elif "all" in datatype:
        default_submods = SUBMODULES
    elif isinstance(datatype, list):
        default_submods = datatype
    else:
        default_submods = [datatype]

    submods = default_submods

    paths: list[Path] = []
    if datafile:
        for file in datafile:
            if isinstance(file, dict):
                (((filepath, file_submods)),) = file.items()
                submods = file_submods or default_submods
            else:
                filepath = file

            path = Path(filepath)
            if path.is_file():
                paths.append(path)
            else:
                paths.extend(find_datafiles(path))
    else:
        paths.extend(find_datafiles(None))

    sim2sumoconfig: dict[Path, dict[str, dict[str, Any]]] = {}
    for datafile_path in paths:
        sim2sumoconfig[datafile_path] = {}
        for submod in submods:
            sim2sumoconfig[datafile_path][submod] = {"arrow": True}

            # Restart properties config
            if submod == "grid":
                # Get rstprops config if it is provided
                rstprops = simconfig.get("rstprops")
                if rstprops:
                    sim2sumoconfig[datafile_path][submod]["rstprops"] = [
                        x.upper() for x in rstprops
                    ]
                else:
                    sim2sumoconfig[datafile_path][submod]["rstprops"] = (
                        DEFAULT_RST_PROPS
                    )

    return sim2sumoconfig
