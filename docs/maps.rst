Maps from simulation results
#################

When including the ``maps`` datatype, sim2sumo computes 2D maps from the
simulation grid and uploads them to Sumo as **standard results**. The maps are
computed per zone and per restart date, plus one map over all zones combined
(named ``all``).

Three standard results are produced:

.. list-table::
   :header-rows: 1
   :widths: 30 50 20

   * - Standard result
     - Quantity
     - Default
   * - ``simulator_hc_thickness``
     - Total hydrocarbon column per fluid, :math:`\sum PORV \cdot S_{hc} / (DX \cdot DY)`
     - oil and gas
   * - ``simulator_mobile_hc_thickness``
     - Mobile hydrocarbon column, i.e. the saturation above the critical
       saturation: :math:`\sum PORV \cdot \max(S_{hc} - S_{crit}, 0) / (DX \cdot DY)`
     - oil (``SOWCR``) and gas (``SGCR``)
   * - ``simulator_average_property``
     - Thickness-weighted vertical average of a grid property
     - PORO, PERMX, PERMY, PERMZ, NTG, PRESSURE, SWAT, SOIL, SGAS

The hydrocarbon column uses the simulator pore volume (``PORV``), so the maps
tie back to the simulator's in-place volumes. The fluid, critical saturation
keyword and averaged property are recorded in the ``data.standard_result``
block of the metadata.

Requirements
=========================
The only input that cannot be derived from the simulation run itself is the
**zonation**, i.e. which K layers belong to which zone. By default sim2sumo
reads the ``simulator_zone_layer_mapping`` standard result exported from RMS
with fmu-dataio, expected at::

    share/results/tables/simulator_zone_layer_mapping/simulator_zone_layer_mapping.parquet

If this file does not exist and no ``zonation`` is configured, the maps step is
skipped with an informational message.

Zone names should be present in the ``stratigraphy`` section of the global
configuration so they resolve to official names. Zones that are not found are
still exported, flagged with ``stratigraphic: false``.

.. note::
   The maps step never fails the forward model. Problems are logged and the
   affected map, date, fluid or the whole step is skipped.

Configuration
=========================
Enable the datatype:

.. code-block:: yaml

    sim2sumo:
        datatypes:
        - summary
        - rft
        - maps

All further settings are optional and live under ``sim2sumo.maps``. The
defaults are:

.. code-block:: yaml

    sim2sumo:
        datatypes:
        - maps
        maps:
            zonation: null         # path to a zranges yaml (see below); default: zone-layer mapping
            all_zones: true        # also make a map over all zones combined
            template: null         # path to a surface file giving the map geometry
            rfactor: 1.0           # refinement when deriving the geometry from the grid
            dates: null            # list of YYYYMMDD to restrict; default: all restart dates
            hc_thickness: [oil, gas]          # total HC column; [] to disable
            mobile_hc_thickness: [oil, gas]   # mobile HC column; [] to disable
            critical_saturation:
                oil: sowcr         # sowcr | sogcr
                gas: sgcr
            average: [PORO, PERMX, PERMY, PERMZ, NTG, PRESSURE, SWAT, SOIL, SGAS]
            tuning:
                zone_avg: false    # collapse zones vertically before gridding (faster, less accurate)
                coarsen: 1         # use every n-th cell in I and J

Map geometry
----------------------
When ``template`` is not given, an unrotated map covering the grid is derived
with ``xtgeo.surface_from_grid3d``; ``rfactor`` controls the resolution
(higher is finer). Alternatively point ``template`` to any surface file that
xtgeo can read; only its geometry is used.

Zonation override
----------------------
Instead of the zone-layer mapping, a yaml file with K ranges per zone can be
given (the format used by grid3d-maps):

.. code-block:: yaml

    zranges:
      - Valysar: [1, 10]
      - Therys: [11, 27]
      - Volon: [28, 32]

Mobile maps
----------------------
Mobile maps need the critical saturation keyword in the INIT file (``SOWCR``,
``SOGCR`` or ``SGCR``), chosen per fluid under ``critical_saturation``. These
are only written by the simulator when end-point scaling is active. If the keyword is missing or contains only undefined values,
the mobile map for that fluid is skipped.

Average properties
----------------------
Only the properties listed above are supported; other names are skipped with a
warning. Static properties (from INIT) give one map per zone, dynamic
properties (from UNRST) one map per zone and date.
