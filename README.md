# chmi-radar-data

Radar data scraping tools and a simple radar data image server.

## Overview

This repository contains tools for downloading and processing radar data provided by the Czech Hydrometeorological Institute, along with a lightweight image server for serving preprocessed radar products. The project is intended for research, experimentation, and integration into larger meteorological or hydrological analysis pipelines.

## Contents

- Radar data scraping and download utilities
- Basic preprocessing and file organization
- Simple image-serving backend for radar products
- Supporting scripts and helpers

## Linux VM and storage

Follow the [VM installation guide](deploy/README.md) to install the native
systemd fetcher and Waitress API. The API listens on localhost port 5000.
The installer can add a second address owned by the VM while keeping access
local to that VM. Keep deployment settings outside the repository.

For local testing, run `python serve.py` and `python radar_data_fetching.py`
from the same working directory. Both read the optional ignored `config.ini`.

Set `hdf_root` and `png_root` independently in `[storage]`. The fetcher uses
the UTC observation timestamp for both paths, for example
`maxz/2026-12/20/*.hdf` and `maxz_png/2026-12/20/*.png`. Existing flat
files remain readable. Image URLs do not depend on the directory layout.

## Image browser

Open [the image browser](http://localhost:5000/) on the server or use the
same port and root path on an authorized client. Choose MAXZ, PseudoCAPPI
2 km or MERGE1H. The browser starts on the newest available MAXZ frame.
Pick a UTC date, select a time from the list, or play the day's images in
order. **Latest** returns to the newest frame for the selected product.
**Open PNG** and the download button use the original transparent image.

**Map** shows a muted [OpenStreetMap](https://www.openstreetmap.org/copyright)
base layer. The browser requests the visible tiles directly from
`tile.openstreetmap.org` and reuses the map during playback. This sends the
client's IP address and the page origin to the tile service. Switch the map
off for local-only viewing. The browser remembers the switch and radar opacity
on this device. If tiles fail to load, the original radar remains visible.

The map uses the shared [CHMI composite grid](https://opendata.chmi.cz/meteorology/weather/radar/radar_popis_cz.pdf#page=19).
The ODIM HDF5 `/where` metadata places the upper-left edge at
(1254222.15, 6702777.85) in EPSG:3857 metres. The grid is 598 × 378
with a projected spacing of 1555.7 metres along both axes. The viewer crops
tiles to these edges and scales both layers together. Other image sizes
display without a map.

Legend values mark the lower bound of each PNG color. MAXZ starts at
4 dBZ and PseudoCAPPI at 7 dBZ after the weak-echo cutoff. MERGE1H shows
the preceding hour's precipitation in millimetres. The converter's clipped
top interval starts at 80 mm. Transparent pixels can indicate a value
below the display cutoff, undetected echoes or missing data.

The browser uses the same access rules as the API. TelcoSense Design styles,
branding, and the Inter and Chivo Mono fonts are bundled in `backend/static`.
No frontend build is required. Font licenses
are included alongside the fonts in `backend/static/assets`.

## Image API

For `maxz`, `pseudocappi2km` or `merge1h`, use `/api/<datatype>/latest`
to fetch the newest PNG directly, or `/api/<datatype>/list?day=latest` to
list its UTC day. An empty archive returns HTTP 404 for the PNG and an empty
array for the list.

Use Python 3.10–3.13 and install `requirements.txt`. List images with
`/api/<datatype>/list?start=<ISO datetime>&end=<ISO datetime>` (inclusive bounds).
Requests exceeding 10,000 images return HTTP 400. Split them into shorter intervals.

Each process caches a sorted index per product. The first request builds it;
later requests use binary search. After 30 seconds, the next request triggers
a background refresh for ordinary range queries. Requests for the latest
image or day wait for a due refresh. Unchanged day directories are reused based on filesystem
metadata. Failed refreshes are logged and keep the previous index;
requests return HTTP 503 if no successful scan exists yet.

Configure the refresh interval:

```python
app = create_app({"IMAGE_INDEX_REFRESH_SECONDS": 30})
```

Run tests (no running server needed; API tests require Flask dependencies):

```sh
python -m unittest discover -s tests -v
```

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.

## Acknowledgements

This output was financed through the project Precipitation Detection and Quantification System Based on Networks of Microwave Links (SS06020416) is co-funded with state support from the Technology Agency of the Czech Republic under the Environment for Life Programme. The project was further funded within the National Recovery Plan from the European Recovery and Resilience Facility.

<p align="center">
  <img src="assets/tacr.png" alt="Technology Agency of the Czech Republic" height="64" />
  &nbsp;&nbsp;&nbsp;&nbsp;
  <img src="assets/eu.png" alt="European Union" height="64" />
</p>
