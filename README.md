# chmi-radar-data

Radar data scraping tools and a simple radar data image server.

## Overview

This repository contains tools for downloading and processing radar data provided by the Czech Hydrometeorological Institute, along with a lightweight image server for serving preprocessed radar products. The project is intended for research, experimentation, and integration into larger meteorological or hydrological analysis pipelines.

## Contents

- Radar data scraping and download utilities
- Basic preprocessing and file organization
- Simple image-serving backend for radar products
- Supporting scripts and helpers

## Usage

Typical workflows include scheduled data downloads, preprocessing, and exposing resulting radar images via HTTP for visualization or further analysis.

## Image listing server

Requires Python 3.9+. List images with
`/api/<datatype>/list?start=<ISO datetime>&end=<ISO datetime>` (inclusive bounds).

Each process caches a sorted index per folder. The first request builds it;
later requests use binary search. After 30 seconds, the next request triggers
a background refresh while serving cached results. File changes appear when
the refresh completes. Failed refreshes are logged and keep the previous index;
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
