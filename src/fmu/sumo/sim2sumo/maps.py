"""Compute maps from reservoir simulation results and upload them to Sumo.

Three standard results are produced per simulation run, zone and restart date:

- ``simulator_hc_thickness``: total hydrocarbon column per fluid
- ``simulator_mobile_hc_thickness``: hydrocarbon column above critical saturation
- ``simulator_average_property``: thickness-weighted vertical average of a
  grid property

The quantities follow the ``use_porv`` method of grid3d-maps, i.e. the
hydrocarbon column per cell is ``PORV * S / (DX * DY)``, so sums tie back to the
simulator's pore volume. Nothing is written to disk; the maps are uploaded
directly through the dispatcher like the rest of sim2sumo.
"""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import pyarrow.parquet as pq
import xtgeo
from fmu.dataio import ExportData
from fmu.dataio._metadata import generate_metadata
from fmu.datamodels.fmu_results.standard_result import AnyStandardResult
from fmu.datamodels.standard_results.enums import StandardResultName
from numpy import ma
from resdata.grid import Grid
from resdata.resfile import ResdataRestartFile
from xtgeo.grid3d import _gridprop_import_eclrun as eclrun
from xtgeo.io._file import FileWrapper

from ._units import get_all_properties_units, get_datafile_unit_system
from .common import yaml_load
from .config import (
    MAPS_SUBMODULE,
    ZONE_LAYER_MAPPING_RELATIVE_PATH,
    MapsConfig,
    Sim2SumoConfig,
)
from .grid3d import convert_xtgeo_to_sumo_file
from .version import version

if TYPE_CHECKING:
    from numpy.typing import NDArray

logger = logging.getLogger(__name__)

ALL_ZONES_NAME = "all"
ALL_ZONES_CODE = 999

# Minimum planar cell area used when dividing pore volume by area,
# to avoid blowing up degenerate cells (same as grid3d-maps).
MIN_CELL_AREA = 10.0

PROPERTY_ATTRIBUTES: dict[str, str] = {
    "PORO": "porosity",
    "PERMX": "permeability",
    "PERMY": "permeability",
    "PERMZ": "permeability",
    "NTG": "net_gross",
    "SWAT": "saturation",
    "SOIL": "saturation",
    "SGAS": "saturation",
    "PRESSURE": "pressure",
}
"""Properties allowed in ``simulator_average_property`` and their attribute."""

STATIC_PROPERTIES = {"PORO", "PERMX", "PERMY", "PERMZ", "NTG"}
"""Properties read from the INIT file (no time dependence)."""

CRITICAL_KEYWORDS: dict[str, str] = {
    "sowcr": "SOWCR",
    "sogcr": "SOGCR",
    "sgcr": "SGCR",
}


class GridArrays:
    """Plain numpy arrays describing the simulation grid geometry."""

    def __init__(self, grid: xtgeo.Grid) -> None:
        actnum = ma.filled(grid.get_actnum().values, 0)
        xc, yc, _zc = grid.get_xyz(asmasked=False)
        dz = ma.filled(grid.get_dz(asmasked=False).values, 0.0)
        dz[actnum == 0] = 0.0

        self.actnum: NDArray[np.int_] = actnum
        self.xc: NDArray[np.float64] = ma.filled(xc.values, 0.0)
        self.yc: NDArray[np.float64] = ma.filled(yc.values, 0.0)
        self.dz: NDArray[np.float64] = dz
        self.dx: NDArray[np.float64] = ma.filled(grid.get_dx().values, 0.0)
        self.dy: NDArray[np.float64] = ma.filled(grid.get_dy().values, 0.0)

        area = self.dx * self.dy
        area[area < MIN_CELL_AREA] = MIN_CELL_AREA
        self.area: NDArray[np.float64] = area


# --------------------------------------------------------------------------- #
# Zonation
# --------------------------------------------------------------------------- #


def _zonation_from_zone_layer_mapping(path: Path) -> dict[str, list[int]]:
    """Read a ``simulator_zone_layer_mapping`` parquet (LAYER, ZONE)."""
    table = pq.read_table(path).to_pydict()
    zonation: dict[str, list[int]] = {}
    for layer, zone in zip(table["LAYER"], table["ZONE"], strict=True):
        zonation.setdefault(str(zone), []).append(int(layer))
    return zonation


def _zonation_from_zranges_yaml(path: Path) -> dict[str, list[int]]:
    """Read a grid3d-maps style ``zranges`` yaml.

    Format::

        zranges:
          - Valysar: [1, 10]
          - Therys: [11, 27]
    """
    content = yaml_load(path)
    zranges = content.get("zranges") if isinstance(content, dict) else None
    if not zranges:
        raise ValueError(f"No 'zranges' found in zonation file {path}")

    zonation: dict[str, list[int]] = {}
    for entry in zranges:
        ((zone, krange),) = entry.items()
        k1, k2 = int(krange[0]), int(krange[1])
        zonation[str(zone)] = list(range(k1, k2 + 1))
    return zonation


def load_zonation(
    maps_config: MapsConfig, runpath: Path
) -> dict[str, list[int]] | None:
    """Load the zone -> K-layers mapping, or None when not available.

    Returns:
        Mapping of zone name to a list of 1-based K layers, or None.
    """
    if maps_config.zonation is not None:
        path = maps_config.zonation
        if not path.is_absolute():
            path = runpath / path
        if not path.is_file():
            logger.error("Configured zonation file %s not found.", path)
            return None
        if path.suffix == ".parquet":
            return _zonation_from_zone_layer_mapping(path)
        return _zonation_from_zranges_yaml(path)

    default_path = runpath / ZONE_LAYER_MAPPING_RELATIVE_PATH
    if default_path.is_file():
        return _zonation_from_zone_layer_mapping(default_path)

    logger.info(
        "No zonation available for maps: %s does not exist and no "
        "'zonation' is configured. Skipping maps.",
        default_path,
    )
    return None


def build_zone_property(
    grid: xtgeo.Grid, zonation: dict[str, list[int]]
) -> tuple[NDArray[np.int_], dict[str, int]]:
    """Build a 3D integer zone array and the zone name -> code mapping."""
    zoneprop = np.zeros(grid.dimensions, dtype=np.int32)
    codes: dict[str, int] = {}
    for code, (zone, layers) in enumerate(zonation.items(), start=1):
        for layer in layers:
            if 1 <= layer <= grid.nlay:
                zoneprop[:, :, layer - 1] = code
            else:
                logger.warning(
                    "Zone %s refers to layer %s outside grid (nlay=%s).",
                    zone,
                    layer,
                    grid.nlay,
                )
        codes[zone] = code
    return zoneprop, codes


def warn_zones_not_in_stratigraphy(
    zones: list[str], config: Sim2SumoConfig
) -> None:
    """Warn about zone names that will not resolve to official names."""
    stratigraphy = config.global_config.stratigraphy or {}
    missing = [zone for zone in zones if zone not in stratigraphy]
    if missing:
        logger.warning(
            "Zone names not found in stratigraphy and will be exported with "
            "'stratigraphic: false': %s",
            ", ".join(missing),
        )


# --------------------------------------------------------------------------- #
# Map template
# --------------------------------------------------------------------------- #


def make_template(
    grid: xtgeo.Grid, maps_config: MapsConfig, runpath: Path
) -> xtgeo.RegularSurface | None:
    """Make the map geometry, either from a file or derived from the grid."""
    if maps_config.template is not None:
        path = maps_config.template
        if not path.is_absolute():
            path = runpath / path
        if not path.is_file():
            logger.error("Configured map template %s not found.", path)
            return None
        template = xtgeo.surface_from_file(path)
    else:
        template = xtgeo.surface_from_grid3d(
            grid, template=None, rfactor=maps_config.rfactor
        )
    template.values = 0.0
    return template


# --------------------------------------------------------------------------- #
# Simulator data
# --------------------------------------------------------------------------- #


def get_restart_dates(datafile: Path, dates: list[str] | None) -> list[str]:
    """Return restart dates as ``YYYYMMDD`` strings, optionally restricted."""
    grid = Grid(str(datafile.with_suffix(".EGRID")))
    restart = ResdataRestartFile(grid, str(datafile.with_suffix(".UNRST")))
    available = [
        datetime.strftime(entry[1], "%Y%m%d") for entry in restart.time_list()
    ]
    if dates is None:
        return available

    selected = [date for date in dates if date in available]
    for date in dates:
        if date not in available:
            logger.warning(
                "Date %s is not present in the restart file and is skipped.",
                date,
            )
    return selected


def read_init_arrays(
    init_path: Path, grid: xtgeo.Grid, names: list[str]
) -> dict[str, NDArray[np.float64]]:
    """Read INIT properties as filled numpy arrays (0 where undefined)."""
    found = eclrun.find_gridprop_from_init_file(str(init_path), names, grid)
    return {
        prop["name"]: ma.filled(prop["values"], 0.0).astype(np.float64)
        for prop in found
    }


def read_restart_array(
    restart_path: Path, grid: xtgeo.Grid, name: str, date: str
) -> NDArray[np.float64] | None:
    """Read one restart property for a date, or None if it is missing."""
    try:
        prop = eclrun.import_gridprop_from_restart(
            FileWrapper(str(restart_path)), name, grid, int(date)
        )
    except (ValueError, KeyError):
        return None
    return ma.filled(prop["values"], 0.0).astype(np.float64)


def read_saturations(
    restart_path: Path, grid: xtgeo.Grid, date: str
) -> dict[str, NDArray[np.float64]] | None:
    """Return SWAT, SGAS and derived SOIL for a date, clipped to [0, 1]."""
    swat = read_restart_array(restart_path, grid, "SWAT", date)
    if swat is None:
        logger.warning("SWAT missing for date %s, skipping date.", date)
        return None
    sgas = read_restart_array(restart_path, grid, "SGAS", date)
    if sgas is None:
        sgas = np.zeros_like(swat)
    soil = np.clip(1.0 - swat - sgas, 0.0, 1.0)
    return {
        "SWAT": np.clip(swat, 0.0, 1.0),
        "SGAS": np.clip(sgas, 0.0, 1.0),
        "SOIL": soil,
    }


# --------------------------------------------------------------------------- #
# Metadata and upload
# --------------------------------------------------------------------------- #


def generate_map_meta(
    surface: xtgeo.RegularSurface,
    *,
    zone: str,
    tagname: str,
    content: str,
    standard_result: dict[str, Any],
    config: Sim2SumoConfig,
    content_metadata: dict[str, Any] | None = None,
    unit: str | None = None,
    date: str | None = None,
) -> dict[str, Any]:
    """Generate fmu-dataio metadata for a map, tagged as a standard result.

    Args:
        standard_result: Fields for the ``standard_result`` block, including
            ``name``. Validated against ``AnyStandardResult``.
    """
    exp_args: dict[str, Any] = {
        "config": config.global_config,
        "name": zone,
        "tagname": tagname,
        "content": content,
        "classification": "internal",
        "rep_include": True,
    }
    if content_metadata:
        exp_args["content_metadata"] = content_metadata
    if unit:
        exp_args["unit"] = unit
    if date:
        exp_args["timedata"] = [[date]]

    export_config = ExportData(**exp_args)._export_config
    export_config = export_config.with_tracklog_source(
        "fmu-sumo-sim2sumo", version
    )
    export_config = export_config.with_standard_result(
        AnyStandardResult.model_validate(standard_result)
    )
    return generate_metadata(export_config, surface)


def _dispatch_surface(
    surface: xtgeo.RegularSurface,
    metadata: dict[str, Any],
    dispatcher: Any,
) -> None:
    sumo_file = convert_xtgeo_to_sumo_file(surface, metadata)
    if sumo_file is None:
        logger.warning("Map %s returned nothing", metadata.get("file"))
        return
    dispatcher.add(sumo_file)


# --------------------------------------------------------------------------- #
# Map computation
# --------------------------------------------------------------------------- #


class MapRun:
    """State for computing maps for one simulation run."""

    def __init__(
        self,
        datafile: Path,
        config: Sim2SumoConfig,
        dispatcher: Any,
        grid: xtgeo.Grid,
        template: xtgeo.RegularSurface,
        zoneprop: NDArray[np.int_],
        zone_codes: dict[str, int],
    ) -> None:
        self.datafile = datafile
        self.config = config
        self.maps_config = config.maps
        self.dispatcher = dispatcher
        self.grid = grid
        self.template = template
        self.geometry = GridArrays(grid)
        self.zoneprop = zoneprop
        self.zone_codes = dict(zone_codes)
        if self.maps_config.all_zones:
            self.zone_codes[ALL_ZONES_NAME] = ALL_ZONES_CODE

        unit_system = get_datafile_unit_system(str(datafile))
        self.property_units = get_all_properties_units(unit_system)
        self.length_unit = self.property_units["DZ"]
        self.gridding = {
            "zone_avg": self.maps_config.tuning.zone_avg,
            "coarsen": self.maps_config.tuning.coarsen,
        }

    # -- helpers ----------------------------------------------------------- #

    def _zone_arrays(self, zone: str) -> tuple[NDArray[np.int_], int]:
        """Zone property and code to pass to xtgeo for a given zone name."""
        if zone == ALL_ZONES_NAME:
            zoneprop = np.full_like(self.zoneprop, ALL_ZONES_CODE)
            zoneprop[self.zoneprop == 0] = 0
            return zoneprop, ALL_ZONES_CODE
        return self.zoneprop, self.zone_codes[zone]

    def _hc_thickness_map(
        self, hcpfz: NDArray[np.float64], zone: str
    ) -> xtgeo.RegularSurface:
        zoneprop, code = self._zone_arrays(zone)
        surface = self.template.copy()
        surface.hc_thickness_from_3dprops(
            xprop=self.geometry.xc,
            yprop=self.geometry.yc,
            hcpfzprop=hcpfz,
            zoneprop=zoneprop,
            zone_minmax=(code, code),
            dzprop=self.geometry.dz,
            zone_avg=self.maps_config.tuning.zone_avg,
            coarsen=self.maps_config.tuning.coarsen,
        )
        return surface

    def _average_map(
        self, values: NDArray[np.float64], zone: str
    ) -> xtgeo.RegularSurface:
        zoneprop, code = self._zone_arrays(zone)
        surface = self.template.copy()
        surface.avg_from_3dprop(
            xprop=self.geometry.xc,
            yprop=self.geometry.yc,
            mprop=values,
            dzprop=self.geometry.dz,
            zoneprop=zoneprop,
            zone_minmax=(code, code),
            zone_avg=self.maps_config.tuning.zone_avg,
            coarsen=self.maps_config.tuning.coarsen,
        )
        return surface

    def _hcpfz(
        self, porv: NDArray[np.float64], saturation: NDArray[np.float64]
    ) -> NDArray[np.float64]:
        hcpfz = porv * saturation / self.geometry.area
        hcpfz[self.geometry.actnum == 0] = 0.0
        return hcpfz

    def _upload(
        self,
        surface: xtgeo.RegularSurface,
        *,
        zone: str,
        tagname: str,
        content: str,
        standard_result: dict[str, Any],
        unit: str | None,
        date: str | None,
        content_metadata: dict[str, Any] | None = None,
    ) -> None:
        metadata = generate_map_meta(
            surface,
            zone=zone,
            tagname=tagname,
            content=content,
            content_metadata=content_metadata,
            unit=unit,
            date=date,
            standard_result={**standard_result, **self.gridding},
            config=self.config,
        )
        _dispatch_surface(surface, metadata, self.dispatcher)
        logger.info(
            "Map %s: zone=%s tag=%s date=%s",
            standard_result["name"],
            zone,
            tagname,
            date,
        )

    # -- per-date work ----------------------------------------------------- #

    def hc_thickness_for_date(
        self,
        date: str,
        porv: NDArray[np.float64],
        saturations: dict[str, NDArray[np.float64]],
    ) -> None:
        for fluid in self.maps_config.hc_thickness:
            hcpfz = self._hcpfz(porv, saturations["S" + fluid.upper()])
            for zone in self.zone_codes:
                try:
                    surface = self._hc_thickness_map(hcpfz, zone)
                    self._upload(
                        surface,
                        zone=zone,
                        tagname=f"{fluid}thickness",
                        content="thickness",
                        standard_result={
                            "name": StandardResultName.simulator_hc_thickness,
                            "fluid": fluid,
                            "method": "use_porv",
                        },
                        unit=self.length_unit,
                        date=date,
                    )
                except Exception as err:
                    logger.warning(
                        "Could not make %s thickness map for zone %s date %s: %s",
                        fluid,
                        zone,
                        date,
                        err,
                    )

    def mobile_hc_thickness_for_date(
        self,
        date: str,
        porv: NDArray[np.float64],
        saturations: dict[str, NDArray[np.float64]],
        critical: dict[str, NDArray[np.float64]],
    ) -> None:
        mobile_cfg = self.maps_config.mobile_hc_thickness
        for fluid, keyword in (
            ("oil", mobile_cfg.oil),
            ("gas", mobile_cfg.gas),
        ):
            if keyword is False:
                continue
            crit_name = CRITICAL_KEYWORDS[keyword]
            if crit_name not in critical:
                continue  # Already logged when INIT arrays were read

            mobile = np.clip(
                saturations["S" + fluid.upper()] - critical[crit_name],
                0.0,
                1.0,
            )
            hcpfz = self._hcpfz(porv, mobile)
            for zone in self.zone_codes:
                try:
                    surface = self._hc_thickness_map(hcpfz, zone)
                    self._upload(
                        surface,
                        zone=zone,
                        tagname=f"mobile_{fluid}thickness",
                        content="thickness",
                        standard_result={
                            "name": (
                                StandardResultName.simulator_mobile_hc_thickness
                            ),
                            "fluid": fluid,
                            "method": "use_porv",
                            "critical_saturation": crit_name,
                        },
                        unit=self.length_unit,
                        date=date,
                    )
                except Exception as err:
                    logger.warning(
                        "Could not make mobile %s thickness map for zone %s "
                        "date %s: %s",
                        fluid,
                        zone,
                        date,
                        err,
                    )

    def average_maps(
        self,
        prop_name: str,
        values: NDArray[np.float64],
        date: str | None,
    ) -> None:
        attribute = PROPERTY_ATTRIBUTES[prop_name]
        for zone in self.zone_codes:
            try:
                surface = self._average_map(values, zone)
                self._upload(
                    surface,
                    zone=zone,
                    tagname=f"average_{prop_name}",
                    content="property",
                    content_metadata={
                        "attribute": attribute,
                        "is_discrete": False,
                    },
                    standard_result={
                        "name": StandardResultName.simulator_average_property,
                        "property": prop_name,
                    },
                    unit=self.property_units.get(prop_name),
                    date=date,
                )
            except Exception as err:
                logger.warning(
                    "Could not make average map of %s for zone %s date %s: %s",
                    prop_name,
                    zone,
                    date,
                    err,
                )


def _split_average_properties(maps_config: MapsConfig) -> tuple[list, list]:
    """Split configured average properties into static and dynamic ones."""
    static, dynamic = [], []
    for prop in maps_config.average:
        if prop not in PROPERTY_ATTRIBUTES:
            logger.warning(
                "Property %s is not supported for average maps and is skipped. "
                "Supported: %s",
                prop,
                ", ".join(PROPERTY_ATTRIBUTES),
            )
        elif prop in STATIC_PROPERTIES:
            static.append(prop)
        else:
            dynamic.append(prop)
    return static, dynamic


def _valid_critical_saturation(
    values: NDArray[np.float64], actnum: NDArray[np.int_], name: str
) -> NDArray[np.float64] | None:
    """Return a usable critical saturation array, or None.

    Simulators may write the keyword with undefined values (e.g. -1e20) when
    end-point scaling is not active. Undefined values in active cells are set
    to 0 (no reduction); if no active cell has a valid value the array is
    unusable and None is returned.
    """
    valid = (values >= 0.0) & (values <= 1.0)
    active = actnum != 0
    if not np.any(valid & active):
        logger.info(
            "%s has no valid values (all undefined); mobile maps for that "
            "fluid are skipped.",
            name,
        )
        return None
    if not np.all(valid[active]):
        logger.warning(
            "%s has undefined values in %d active cells; treated as 0.",
            name,
            int(np.count_nonzero(~valid & active)),
        )
    cleaned = values.copy()
    cleaned[~valid] = 0.0
    return cleaned


def _required_critical_keywords(maps_config: MapsConfig) -> list[str]:
    keywords = []
    mobile_cfg = maps_config.mobile_hc_thickness
    for keyword in (mobile_cfg.oil, mobile_cfg.gas):
        if keyword is not False:
            keywords.append(CRITICAL_KEYWORDS[keyword])
    return keywords


def upload_maps_for_run(
    datafile: Path, config: Sim2SumoConfig, dispatcher: Any
) -> None:
    """Compute and upload all configured maps for one simulation run."""
    maps_config = config.maps
    runpath = Path.cwd()
    datafile = Path(datafile).resolve()

    zonation = load_zonation(maps_config, runpath)
    if not zonation:
        return

    grid = xtgeo.grid_from_file(str(datafile.with_suffix(".EGRID")))
    template = make_template(grid, maps_config, runpath)
    if template is None:
        return

    zoneprop, zone_codes = build_zone_property(grid, zonation)
    warn_zones_not_in_stratigraphy(list(zone_codes), config)

    run = MapRun(
        datafile, config, dispatcher, grid, template, zoneprop, zone_codes
    )

    init_path = datafile.with_suffix(".INIT")
    restart_path = datafile.with_suffix(".UNRST")

    static_props, dynamic_props = _split_average_properties(maps_config)
    need_hc = bool(maps_config.hc_thickness) or bool(
        _required_critical_keywords(maps_config)
    )

    init_names = list(static_props)
    if need_hc:
        init_names.append("PORV")
        init_names.extend(_required_critical_keywords(maps_config))
    init_arrays = (
        read_init_arrays(init_path, grid, init_names) if init_names else {}
    )

    for prop in static_props:
        if prop in init_arrays:
            run.average_maps(prop, init_arrays[prop], date=None)
        else:
            logger.warning("%s not found in %s, skipped.", prop, init_path)

    porv = init_arrays.get("PORV")
    if need_hc and porv is None:
        logger.warning(
            "PORV not found in %s; HC thickness maps are skipped.", init_path
        )
        need_hc = False

    critical = {}
    for crit_name in _required_critical_keywords(maps_config):
        if crit_name not in init_arrays:
            logger.info(
                "%s not found in %s; mobile maps for that fluid are skipped.",
                crit_name,
                init_path,
            )
            continue
        values = _valid_critical_saturation(
            init_arrays[crit_name], run.geometry.actnum, crit_name
        )
        if values is not None:
            critical[crit_name] = values

    if not need_hc and not dynamic_props:
        return

    for date in get_restart_dates(datafile, maps_config.dates):
        saturations = read_saturations(restart_path, grid, date)
        if saturations is None:
            continue

        if need_hc and porv is not None:
            run.hc_thickness_for_date(date, porv, saturations)
            if critical:
                run.mobile_hc_thickness_for_date(
                    date, porv, saturations, critical
                )

        for prop in dynamic_props:
            if prop in saturations:
                values = saturations[prop]
            else:
                values = read_restart_array(restart_path, grid, prop, date)
                if values is None:
                    logger.warning(
                        "%s not found in restart for date %s, skipped.",
                        prop,
                        date,
                    )
                    continue
            run.average_maps(prop, values, date=date)


def upload_maps(config: Sim2SumoConfig, dispatcher: Any) -> None:
    """Compute and upload maps for all simulation runs with ``maps`` enabled.

    Never raises; problems are logged and the step is skipped.
    """
    for datafile, submods in config.sim2sumo.items():
        if MAPS_SUBMODULE not in submods:
            continue
        try:
            upload_maps_for_run(datafile, config, dispatcher)
        except Exception as err:
            logger.error(
                "Maps for %s failed and are skipped: %s", datafile, err
            )
