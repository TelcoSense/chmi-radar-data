# chmi-radar-data

Browse ČHMÚ radar and air temperature images alongside TelcoTemp and TelcoRain.

## Overview

The fetcher converts Czech Hydrometeorological Institute radar products to
PNG and saves the institute's interpolated temperature images. The browser
and HTTP API use the same local archive.

## Linux VM and storage

Follow the [VM installation guide](deploy/README.md) to install the native
systemd fetcher and Waitress API. The API listens on localhost port 5000.
The installer can add a second address owned by the VM while keeping access
local to that VM. Keep deployment settings outside the repository.

On an existing VM, [enable automatic deployment](deploy/README.md#automatic-deployment)
once from the Git checkout. The VM checks public GitHub `main` about once a
minute over HTTPS, builds and tests new releases, then restarts both
services. Failed startup checks restore the previous installation.

For local testing, run `python serve.py` and `python radar_data_fetching.py`
from the same working directory. Both read the optional ignored `config.ini`.

Set `hdf_root` and `png_root` independently in `[storage]`. The fetcher uses
the UTC observation timestamp for both paths, for example
`maxz/2026-12/20/*.hdf` and `maxz_png/2026-12/20/*.png`. Existing flat
files remain readable. Image URLs do not depend on the directory layout.

## TelcoTemp and TelcoRain

The API reads the existing PNGs in place. The ČHMÚ fetcher never creates,
changes or deletes files in these four archives. Override the defaults
under `[storage]` in `config.ini`. An empty value disables the corresponding
product and its API routes.

| Product | API name | Storage key | Default folder |
| --- | --- | --- | --- |
| TelcoTemp from commercial microwave links | `tempcz` | `tempcz_root` | `/mnt/data/telcotemp/outputs_cml` |
| TelcoTemp reference from ČHMÚ stations | `tempref` | `tempref_root` | `/mnt/data/telcotemp/outputs_meteo` |
| TelcoRain rolling one-hour totals | `rainsum` | `rainsum_root` | `/mnt/data/telcorain/outputs_sum` |
| TelcoRain intensity | `raincz` | `raincz_root` | `/mnt/data/telcorain/outputs_web` |

Each root contains `YYYY-MM/DD/YYYY-MM-DD_HHMM_score.png`. TelcoTemp
labels the start of each UTC hour and reports the median source temperature
as `median_temperature_c`. TelcoRain labels interval ends every ten minutes.
Its `rain_score` is a unitless score from the filename. The map shows
millimetres for totals and millimetres per hour for intensity.

The viewer matches the TelcoSense web app's Web Mercator overlays.
Both TelcoRain products span 48.047° to 51.458° N and 11.267° to 19.624° E.
Both TelcoTemp products span 48.5525° to 51.0557° N and 12.0905° to 18.8591° E.
The viewer assumes TelcoTemp's `static_chmi` palette. Older palettes and custom
geographic extents can give incorrect readings. Check the producer settings
before interpreting older maps.

## Air temperature

The **ČHMÚ temperature** tab shows [ČHMÚ's interpolated air temperature at 2 m](https://www.chmi.cz/namerena-data/data-z-mericich-stanic/aktualni-teplota).
Station observations are taken every 10 minutes. The images can arrive later.
Each PNG encodes temperature bands for visual comparison. Exact station
readings and ALADIN forecasts are outside the scope of this archive.

The fetcher polls the [public website map feed](https://data-provider.chmi.cz/api/map/init/aktualni-pocasi.aktualni-teplota)
every minute in a separate thread for the two newest observation times.
At startup and every five minutes it also checks up to 12 missing frames,
newest first, from the site's rolling two-day timeline. The
website feed may change independently of the radar open-data service.
Already archived files stay available during upstream outages.

The fetcher stores the original transparent PNGs under
`png_root/temperature_png/YYYY-MM/DD/`. Each filename contains the UTC
timestamp and estimated median in °C, e.g. `temperature_20261220191000_5.0.png`.
The image list returns this value as `median_temperature_c`. For the latest image use
[`/api/temperature/latest`](http://localhost:5000/api/temperature/latest).

**Median** estimates the middle temperature across the map. Each opaque
pixel with a known ČHMÚ color contributes the midpoint of its temperature
band, e.g. 5 °C for 4–6 °C. All such pixels count equally. With an even
number of pixels the two central values are averaged. The result reflects
the resolution of the color bands. Images without a usable score retain
the plain timestamp filename and the browser shows a dash.

## Image browser

Open [the image browser](http://localhost:5000/) on the server or use the
same port and root path on an authorized client. The browser starts on the newest available MAXZ frame.
Choose a product to see its **Daily availability** from January 2025.
Each year has one horizontal bar. Teal marks complete days, amber marks
partial days and gray marks days with no images. Future dates stay blank.
Hover for counts and click to open a date. On a touchscreen, tap a month
in the bar and choose a day. Keyboard users can move by day with Left and
Right, move by week with Up and Down, and press Enter to select.

Pick a UTC date, select a time from the list, or play the day's images in
order. **Latest** follows the newest frame, checking the local API every
30 seconds while the tab is visible. Selecting a date or frame or starting
playback stops automatic updates until you click **Latest** again.
**Open PNG** and the download button use the original transparent image.
**Saved to** shows the full path of the selected PNG on the server, including
its actual product and date folders. Click the path to select it for copying.

The footer shows the release version plus the short Git commit ID, e.g.
`v1.1.0+abc1234`. The updater runs `git archive`, which substitutes the
commit ID through `.gitattributes`. A development checkout shows
`v1.1.0-dev`. For a numbered release, change the text of `#appVersion`
in `backend/templates/browser.html`.

**Map** shows a muted [OpenStreetMap](https://www.openstreetmap.org/copyright)
base layer. The browser requests the visible tiles directly from
`tile.openstreetmap.org` and reuses the map during playback. This sends the
client's IP address and the page origin to the tile service. Switch the map
off for local-only viewing. The browser remembers the switch and image opacity
on this device. If tiles fail to load, the original image remains visible.

Use **+** and **−** or the mouse wheel to zoom up to 16×. The wheel
zooms around the pointer. Drag to pan and use **Fit whole image** to reset.
The header and product tabs stay visible when you scroll.

**Shift-click** a point, or tap on a touchscreen, to pin its coordinates
and read its color band in dBZ, mm or °C. The reading follows the same
location during playback. Press **Escape** or select **×** to clear it.
The viewer samples the original PNG independently of opacity and map tiles.
Transparent pixels have no numeric reading. Switching between radar and
temperature resets the view because the two grids cover different areas.

Radar layers use the shared [CHMI composite grid](https://opendata.chmi.cz/meteorology/weather/radar/radar_popis_cz.pdf#page=19).
The ODIM HDF5 `/where` metadata places the upper-left edge at
(1254222.15, 6702777.85) in EPSG:3857 metres. The grid is 598 × 378
with a projected spacing of 1555.7 metres along both axes. The viewer crops
tiles to these edges and scales both layers together. Temperature uses
the 999 × 571 raster's own geographic bounds projected into Web Mercator.
Hover over a temperature color to see its range in °C. Images with
unexpected dimensions display without a map.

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

For `maxz`, `pseudocappi2km`, `merge1h`, `temperature` and the four TelcoSense
products above, use `/api/<datatype>/latest`
to fetch the newest PNG directly, or `/api/<datatype>/list?day=latest` to
list its UTC day. An empty archive returns HTTP 404 for the PNG and an empty
array for the list.

`/api/<datatype>/availability` returns `expected` time slots per full UTC
day and a `days` object mapping dates from 2025 onward to occupied slots.
Dates with zero slots are omitted. MAXZ and PseudoCAPPI have 288 daily
slots, TelcoTemp has 24 and the others have 144. Multiple files in the
same slot count once and remain individually accessible in the list.

Append `&include_path=1` to a list query to include the server-side PNG
path in each record. The browser uses this option. All authorized viewers
can see these paths. Ordinary list responses keep their original fields.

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

For an optional browser check, install Playwright and its Chromium browser
in a development environment and run `python -m tests.browser_map` from the
repository root. This check uses local image fixtures and simulated map tiles.

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.

## Acknowledgements

This output was financed through the project Precipitation Detection and Quantification System Based on Networks of Microwave Links (SS06020416) is co-funded with state support from the Technology Agency of the Czech Republic under the Environment for Life Programme. The project was further funded within the National Recovery Plan from the European Recovery and Resilience Facility.

<p align="center">
  <img src="assets/tacr.png" alt="Technology Agency of the Czech Republic" height="64" />
  &nbsp;&nbsp;&nbsp;&nbsp;
  <img src="assets/eu.png" alt="European Union" height="64" />
</p>
