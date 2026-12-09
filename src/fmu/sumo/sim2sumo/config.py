"""Configuration container and builder for sim2sumo."""

from dataclasses import dataclass, field
from datetime import date as date_type
from pathlib import Path
from typing import Any, Literal, Self

from fmu.dataio._global_config import load_global_config
from fmu.datamodels.fmu_results.global_configuration import GlobalConfiguration
from pydantic import BaseModel, ConfigDict, Field, field_validator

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

MAPS_SUBMODULE = "maps"

DEFAULT_AVERAGE_PROPERTIES = [
    "PORO",
    "PERMX",
    "PERMY",
    "PERMZ",
    "NTG",
    "PRESSURE",
    "SWAT",
    "SOIL",
    "SGAS",
]

ZONE_LAYER_MAPPING_RELATIVE_PATH = Path(
    "share/results/tables/simulator_zone_layer_mapping/"
    "simulator_zone_layer_mapping.parquet"
)

Fluid = Literal["oil", "gas"]
OilCriticalKeyword = Literal["sowcr", "sogcr"]
GasCriticalKeyword = Literal["sgcr"]


class MapsTuning(BaseModel):
    """Speed/approximation settings for the map gridding."""

    model_config = ConfigDict(extra="forbid")

    zone_avg: bool = False
    """Collapse each zone along K per IJ column before gridding (faster)."""

    coarsen: int = Field(default=1, ge=1)
    """Only use every n-th cell in I and J when gridding."""


class CriticalSaturationConfig(BaseModel):
    """Which critical saturation keyword to use per fluid for mobile maps."""

    model_config = ConfigDict(extra="forbid")

    oil: OilCriticalKeyword = "sowcr"
    gas: GasCriticalKeyword = "sgcr"


class MapsConfig(BaseModel):
    """Configuration for the ``maps`` submodule.

    All fields have defaults so the block can be omitted entirely.
    """

    model_config = ConfigDict(extra="forbid")

    zonation: Path | None = None
    """Optional zonation override, a yaml file with ``zranges``. When unset,
    the ``simulator_zone_layer_mapping`` standard result is auto-discovered."""

    all_zones: bool = True
    """Also produce maps over all zones combined, named ``all``."""

    template: Path | None = None
    """Optional surface file giving the map geometry. When unset the geometry
    is derived from the grid."""

    rfactor: float = Field(default=1.0, gt=0)
    """Refinement factor when deriving the map geometry from the grid."""

    dates: list[str] | None = None
    """Restrict to these restart dates (``YYYYMMDD``). Default is all."""

    hc_thickness: list[Fluid] = Field(default_factory=lambda: ["oil", "gas"])
    """Fluids to make total hydrocarbon thickness maps for."""

    mobile_hc_thickness: list[Fluid] = Field(
        default_factory=lambda: ["oil", "gas"]
    )
    """Fluids to make mobile hydrocarbon thickness maps for."""

    critical_saturation: CriticalSaturationConfig = Field(
        default_factory=CriticalSaturationConfig
    )
    """Critical saturation keyword per fluid used for the mobile maps."""
    average: list[str] = Field(
        default_factory=lambda: list(DEFAULT_AVERAGE_PROPERTIES)
    )
    tuning: MapsTuning = Field(default_factory=MapsTuning)

    @field_validator("dates", mode="before")
    @classmethod
    def _normalise_dates(cls, value: Any) -> list[str] | None:
        if value is None:
            return None
        normalised = []
        for entry in value:
            if isinstance(entry, date_type):
                normalised.append(entry.strftime("%Y%m%d"))
            else:
                normalised.append(str(entry).replace("-", ""))
        return normalised

    @field_validator("average", mode="before")
    @classmethod
    def _upper_average(cls, value: Any) -> Any:
        if isinstance(value, list):
            return [str(prop).upper() for prop in value]
        return value


@dataclass
class Sim2SumoConfig:
    """Configuration container for sim2sumo.

    Attributes:
        global_config: Validated FMU global configuration from fmu-dataio.
        sim2sumo: Per-datafile mapping of submodules to their options.
        maps: Settings for the ``maps`` submodule (always resolved, only used
            for datafiles that have ``maps`` enabled).
    """

    global_config: GlobalConfiguration
    sim2sumo: dict[Path, dict[str, dict[str, Any]]] = field(
        default_factory=dict
    )
    maps: MapsConfig = field(default_factory=MapsConfig)

    @classmethod
    def from_global_variables(
        cls, config_path: Path | str | None = None
    ) -> Self:
        """Build a Sim2SumoConfig from a global_variables.yml path.

        The FMU global configuration is loaded via
        ``fmu.dataio._global_config.load_global_config`` which first checks for
        a ``.fmu/`` directory and then falls back to the YAML file at
        *config_path*.  The ``sim2sumo`` section is read from the same YAML
        file (it is not part of the GlobalConfiguration model).

        Args:
            config_path: Path to ``global_variables.yml``.  When *None*,
                ``load_global_config`` will search in the standard locations.

        Returns:
            A fully resolved :class:`Sim2SumoConfig`.
        """
        resolved_path = Path(config_path) if config_path is not None else None
        global_config = load_global_config(resolved_path)

        # The sim2sumo section lives in the same YAML but is not part of
        # GlobalConfiguration. We need to load the raw YAML to get it.
        raw: dict[str, Any] = {}
        if resolved_path is not None:
            raw = yaml_load(resolved_path)
        else:
            # Try the standard location used by load_global_config
            for candidate in [
                Path("fmuconfig/output/global_variables.yml"),
                Path("../../fmuconfig/output/global_variables.yml"),
            ]:
                if candidate.is_file():
                    raw = yaml_load(candidate)
                    break

        simconfig = raw.get("sim2sumo", {})
        sim2sumo_config = _build_sim2sumo_config(simconfig)
        maps_config = MapsConfig.model_validate(simconfig.get("maps") or {})

        return cls(
            global_config=global_config,
            sim2sumo=sim2sumo_config,
            maps=maps_config,
        )


def _build_sim2sumo_config(
    simconfig: dict[str, Any],
) -> dict[Path, dict[str, dict[str, Any]]]:
    """Resolve datafiles and build the per-file submodule config mappings.

    Args:
        simconfig: The ``sim2sumo`` section from the raw YAML config.

    Returns:
        Mapping of datafile paths to their submodule config dicts.
    """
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
