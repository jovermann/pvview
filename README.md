# pvview

pvview is a monitoring tool for solar, home-energy, temperature sensors
and other arbitrary sensors published via MQTT and HTTP. It covers the whole
stack from collecting and storing data (tsdb_collector.py) to providing
a modern grid based dashboard UI (tsdb_server.py).

It is built around a compact day based `.tsdb` file format instead of a continuously
running database service. The collector writes one raw file per UTC day, the
server exposes those files through a REST API and browser dashboard.

There is also an InfluxDB extraction tool to one-time migrate historical InfluxDB
data into the *.tsdb format (tsdb_extract_from_influxdb.py).

Typical data sources are MQTT topics from OpenDTU or sensor gateways and HTTP
JSON endpoints such as Fronius `solar_api` responses.

## Features

- Collect numeric and string values from MQTT topic filters.
- Poll JSON HTTP endpoints and map nested fields into time-series names.
- Store raw daily TSDB files such as `data_2026-03-19.tsdb`.
- Generate downsampled daily files from `1s` through `1h` for fast charts.
- Serve a browser dashboard and REST API from plain TSDB files.
- Define virtual series derived from existing series in the dashboard server.
- Migrate selected measurements and fields from InfluxDB 1.x query APIs.

## Main executables

```text
tsdb_collector.py               MQTT/HTTP collector and TSDB maintenance tool
tsdb_server.py                  REST API and dashboard server
```

## Other tools and files

```text
tsdb.py                         Core TSDB reader/writer implementation
tsdb_extract_from_influxdb.py   InfluxDB-to-TSDB migration tool
dashboard_ui/                   Browser dashboard served by tsdb_server.py
tsdb_collector_ui/              Browser config UI served by tsdb_collector.py
example_configs/                Example collector and InfluxDB configs
tests/                          Python tests and Rust integration tests
```

## Requirements

- Python `>= 3.14`
- `uv` for the examples below
- `paho-mqtt` when collecting from MQTT

Install dependencies:

```bash
uv sync
```

Run tests:

```bash
make test
```

## Quick Start

Generate demo data and start the dashboard:

```bash
uv run python tsdb_collector.py --generate-demo-db 7
mkdir -p data
for f in demo_*.tsdb; do mv "$f" "data/${f/demo_/data_}"; done
uv run python tsdb_collector.py --downsample data/data_*.tsdb
uv run python tsdb_server.py --data-dir data
```

Open the dashboard at:

```text
http://127.0.0.1:8080/
```

For real data, copy one of the example configs and adapt it:

```bash
cp example_configs/tsdb_collector.toml ~/.tsdb_collector.toml
uv run python tsdb_collector.py --ui
```

Then open:

```text
http://127.0.0.1:8081/
```

## Data Files

pvview uses UTC days for file names.

- Raw collector files: `data_YYYY-MM-DD.tsdb`
- Raw exploratory MQTT log files: `mqttlog_YYYY-MM-DD.tsdb`
- Downsampled collector files: `dsda_YYYY-MM-DD.<level>.tsdb`
- Downsampled MQTT log files: `dsmq_YYYY-MM-DD.<level>.tsdb`

Downsample levels include:

```text
1s, 5s, 15s, 1m, 5m, 15m, 1h
```

See [TimeSeriesDbFileFormat.md](TimeSeriesDbFileFormat.md) for TSDB filenames
and binary layouts, and [REST_API.md](REST_API.md) for the dashboard API.

## `tsdb_collector.py`

`tsdb_collector.py` is the main data ingestion and maintenance tool. It can
collect MQTT topics, poll configured HTTP JSON endpoints, create downsampled
files, inspect TSDB files, and serve a small web UI for editing collector
configuration.

By default it reads `~/.tsdb_collector.toml`. The important config keys are:

```toml
mqtt_server = "192.168.1.14:1883"
data_dir = "data"
quantize_timestamps = 100

topics = [
  "solar/ac/power",
  "solar/+/+/power",
  "solar/+/+/voltage",
]

mqttlog_topics = [
  "openmqttgw/+/RTL_433toMQTT/#",
]
```

HTTP polling is configured under `[http]`. See
[example_configs/tsdb_collector.toml](example_configs/tsdb_collector.toml) for a
larger MQTT plus Fronius HTTP setup.

### Collector Setup UI

Start the config UI on the default address:

```bash
uv run python tsdb_collector.py --ui
```

Use a custom config file and port:

```bash
uv run python tsdb_collector.py --config ./collector.toml --ui --ui-port 8091
```

### Discover MQTT Topics

List topics seen during a 60 second window:

```bash
uv run python tsdb_collector.py --mqtt-server 192.168.1.14:1883 --list-topics --timeout 60
```

Filter topic names:

```bash
uv run python tsdb_collector.py --mqtt-server 192.168.1.14:1883 --list-topics --filter 'solar/*'
```

Monitor matching messages continuously:

```bash
uv run python tsdb_collector.py --mqtt-server 192.168.1.14:1883 --monitor --filter 'solar/*'
```

Print an OpenDTU summary for topics below the `solar` root:

```bash
uv run python tsdb_collector.py --mqtt-server 192.168.1.14:1883 --open-dtu-summary --timeout 5
```

### Collect Data

Collect with the default config:

```bash
uv run python tsdb_collector.py
```

Collect into a specific data directory:

```bash
uv run python tsdb_collector.py --config ./collector.toml --collect --data-dir ./data
```

Collect selected MQTT topics without editing the config:

```bash
uv run python tsdb_collector.py \
  --mqtt-server 192.168.1.14:1883 \
  --data-dir ./data \
  --collect \
  --topics 'solar/ac/power' \
  --topics 'solar/+/+/yieldtotal'
```

Collect exploratory MQTT logs into `mqttlog_*.tsdb`:

```bash
uv run python tsdb_collector.py \
  --mqtt-server 192.168.1.14:1883 \
  --data-dir ./data \
  --collect \
  --mqttlog-topics 'openmqttgw/+/RTL_433toMQTT/#'
```

Increase logging:

```bash
uv run python tsdb_collector.py --collect -vv
```

### Maintain and Inspect TSDB Files

Generate demo data:

```bash
uv run python tsdb_collector.py --generate-demo-db 14
```

Create or refresh downsampled files for one raw day:

```bash
uv run python tsdb_collector.py --downsample data/data_2026-03-19.tsdb
```

Downsample several files and overwrite existing outputs:

```bash
uv run python tsdb_collector.py --downsample data/data_2026-03-19.tsdb data/data_2026-03-20.tsdb --force
```

## `tsdb_server.py`

`tsdb_server.py` serves the dashboard UI and a JSON REST API over a directory of
TSDB files. It does not require a database process; it reads the `.tsdb` files
directly from `--data-dir`.

Start the dashboard on the default address:

```bash
uv run python tsdb_server.py --data-dir data
```

Bind to all interfaces to allow connection from other machines:

```bash
uv run python tsdb_server.py --host 0.0.0.0 --port 8080 --data-dir data
```

Use a fallback data directory for older or archived files (e.g. from InfluxDB extracted data).

```bash
uv run python tsdb_server.py --data-dir data --data-dir2 influx_data
```

## Rust TSDB server

Build the release executable in the project root and run it directly.

```bash
make
./tsdb_server --data-dir example_data
```

Cargo is required to build the executable. Launching it uses the dashboard
assets and data files from the checkout.

Open `http://127.0.0.1:8080`. The Rust server defaults to `--data-dir data`
and `--port 8080`. Use `--data-dir2 DIR` to look up missing TSDB files in a
second directory and `--mem-limit MB` to set the retained cache budget
(default 256 MiB). Dashboard, settings, and virtual-series edits write to the
primary data directory. See [REST_API.md](REST_API.md) for the API contract.

To serve the dashboard to other devices on your local network, bind to all
IPv4 interfaces with `--host 0.0.0.0`.

```bash
./tsdb_server --host 0.0.0.0 --port 8080
```

From another device, open `http://<server-lan-ip>:8080`.

Run the Python tests with `make test` and the Rust tests with `cargo test`.
Rust unit tests live alongside the code in `src/`. Cargo automatically
discovers Rust integration tests in `tests/`.

## Views

Choose a view from **Add window**. Drag its title to move it or drag a corner to resize it. The gear opens window settings, including **Move Window** and **Copy Window** to transfer the window and its settings to another saved dashboard. Save the dashboard to keep layout and configuration changes.

The screenshots use recorded data and the **Power2** dashboard settings. Each window occupies the same three columns and three rows as its Heatmap. Views absent from Power2 use saved examples from the same installation.

**Chart**, **Duration**, **Circular chart**, and **Solar Noon Shift** share line settings. Use **Series** to choose measurements. In the gear menu, set the title, series order and colors, dot style, fill opacity, and optional Y minimum and maximum. Click legend entries to toggle traces.

Chart, Bar, Heatmap, Energy balance, and Power states have an overview slider for local panning and zooming. Use **+** to halve the visible span, **−** to double it within the slider limits, and **↺** to restore the window’s initial range.

### Chart

Plot readings against time to see when changes happened and which series moved together. The dashboard time range and granularity control the initial plot. Hover for values, use **Spikes** in the dashboard toolbar to retain more extremes when downsampling, or use the shared line settings to highlight individual traces.

![Power and battery charge plotted over two days](screenshots/views/chart.png)

### Duration

Rank each series’ readings in the selected time range from lowest to highest. At 90% on the horizontal axis, the curve shows the value at or below which roughly 90% of the samples fell. Choose series and use the shared line settings.

![Solar power readings ranked from lowest to highest](screenshots/views/duration.png)

### Circular chart

Plot readings clockwise to compare daily or seasonal patterns. **24h** places local midnight at the bottom and noon at the top.
Choose a resolution from one second to one hour. The default is one minute.
**365d** places January 1 at the bottom and July 1 at the top. Choose
**Day**, **Week**, or **Month** to average hourly readings over rolling intervals
counted back from the latest refresh. The oldest interval can be partial.
The white line marks the latest refresh time. Both views use a rolling period
independent of the dashboard time range.

**24h avg/y** shows a typical day over the last 365 days.
**24h avg/all** uses the entire available history. Each point averages
the readings for the same local time of day, for example 08:00–08:15.
Choose **15m** (default) or **1h**. Missing intervals contribute no readings.
Both views account for daylight saving time and use the latest complete interval.

**365d avg/all** shows the typical year. It averages each completed local day,
then averages matching calendar dates across all available years. Missing days
and February 29 are skipped.

**Zoom** magnifies the center from **1.0 (Auto)** to **10.0**.
At **2.0**, the inner half of the radial scale fills the circle.
The fill fades to transparent at the center.

Select **Prev. 1 year** through **Prev. 5 years** to overlay thinner traces
for the same period ending on the same local date in earlier years. Hover
to compare dates and values. Missing intervals leave gaps. All traces share
the radial scale. Set **Y Min** and **Y Max** in the window settings to keep
that scale fixed across updates.

![Annual solar power profile with January at the bottom and July at the top](screenshots/views/circular.png)

### Stat

Compare the latest readings in the selected time range, with maxima where applicable. **Series** selects rows and **Columns** selects the measurements shown for each row. Settings control the window name, row order, and font size for the main values.

![Inverter readings arranged by device and measurement](screenshots/views/stat.png)

### Bar

Compare series in hourly, daily, weekly, or monthly intervals. Power readings are integrated to kWh and cumulative energy counters are differenced over each interval. Choose the interval in the title and meters under **Series**. Settings control the name, series order and colors, bar width, gap between bars, and gap between interval groups, all in pixels.

![Daily energy production from an AC power series](screenshots/views/bar.png)

### Heatmap

Each column is a date and each row is a time of day. **Series** builds the list of measurements; the first dropdown switches the displayed measurement. Choose a palette, a linear, square-root, cube-root, or logarithmic color scale, and automatic or fixed 50 Hz frequency limits. Select 24–1,440 rows per day and an automatic or fixed date span. **DST** follows local clock changes. **Mask Gaps** fills missing cells from the same time on the previous day. Settings control the name, series order, and gap between cells.

![Daily solar production colored by intensity with time of day on the vertical axis](screenshots/views/heatmap.png)

### MQTT Explorer Table

Inspect the latest payload for each MQTT topic. Filter by message age, sensor type, minimum messages per day, or text in the JSON. Click a column heading to sort. Settings let you rename the table and choose or reorder columns. The chart button transfers selected numeric fields to a new or existing chart, with options to append or replace series.

![Received sensor topics with message ages, rates, and decoded fields](screenshots/views/mqtttable.png)

### Solar Noon Shift

Measure how far the center of each day’s solar production falls before or after 12:00 UTC. Choose the energy-weighted midpoint, the time half the day’s energy was produced, or the midpoint between the first and last readings above 10% or 50% of the daily peak. Choose plain values or moving mean, median, or exponential smoothing (3–180 days), a span of 1–5 or 10 years, and input granularity from raw to hourly. The shared line settings control appearance and series.

![Daily shift in minutes relative to noon UTC](screenshots/views/solarnoon.png)

### Console

Inspect dashboard refreshes, query timings, and diagnostic messages. **API** logs individual requests, **Bar** inserts a visible separator in the log, and **Clear** clears the displayed log. Settings control the title and API logging. The dashboard’s global debug options can add per-bar values and timing details.

![Timestamped dashboard refresh and bar calculation messages](screenshots/views/console.png)

### Energy balance

**Shared energy series.** Energy balance, Energy numbers, Live power flow, and Power states use the same dashboard mapping for solar PV, grid, battery, house, and generator. In **Series**, choose each meter, its units (Auto, W, kW, or MW), sign convention, and color. The picker filters for power series and can include series with unknown units. For a net house meter, leave generation already included in that meter unassigned.

Energy balance shows kWh in one-minute, ten-minute,
hourly, six-hour, daily, weekly, monthly, quarterly, and yearly intervals.
The bin selector shows the automatic averaging interval, for example **Auto (5m)**.
**Auto** uses 1-second averages for minute bars, 1-minute averages for
ten-minute and hourly bars, 5-minute averages for six-hour and daily bars,
and 15-minute averages for longer bars. Select a smaller bin to capture more
changes in flow direction. Smaller bins take longer to load.

**Auto kWh** scales the vertical axis to the visible bars. Choose a fixed
range such as **±50 kWh** to keep the scale steady while scrolling. An up or
down arrow marks a stack that exceeds the range. Hover over the bar for the
full totals. The slider previews the supply and use envelope and loads up to
twenty screens of bars ending at the dashboard's selected end time. The left
edge stops at the first bar with data. Totals are estimates from power samples,
and the tooltip indicates partial coverage.

Set bar width and gap in pixels. Toggle individual categories in the upper and lower legends, or use **Enable All** and **Disable All** in the title.

![Energy imported from the grid shown as daily bars](screenshots/views/energy-balance.png)

### Energy numbers

Add **Energy numbers** for a table of energy supplied and used in kWh. Select
a local calendar year in the title bar or **All** for the entire recorded
history, independent of the dashboard time range. The table uses the same
series, signs, colors, and 15-minute averages as yearly Energy balance bars
in Auto mode. Enable **Hide zero cells** in the window settings to leave
values that round to 0.00 kWh blank. A dash indicates missing readings.

![Supply and use totals by category in kilowatt-hours](screenshots/views/energy-numbers.png)

### Live power flow

Follow the direction and magnitude of current power at each device. The central bus shows total supply, use, and their difference. Battery charge appears inside the battery icon. Hover for meter values. The window uses the shared energy series and colors.

The live
window's settings also offer five icon sizes, a two-line or three-line layout,
and a customizable bus name and icon. Use **Device placement** to set which
side of the bus each device stays on. Arrows and pulses follow the measured
direction of power flow. The header's chart range controls the small meter
charts. They show the last 15 minutes by default and can follow the dashboard's
global range or be turned off.

![Live grid import feeding the house through the inverter bus](screenshots/views/live-energy.png)

### Power states

Add **Power states** to see separate strips for grid import, idle, and feed-in,
battery charge states, and PV and generator production. It uses the shared
energy series and colors. The title controls set the bin size and range, and
the window settings control power thresholds, battery charge thresholds, and
the battery charge series, and the power that gives full color. Stronger readings fade toward white. Mean
power or charge selects the state for most bins. **Peak** and **Avg** shade
the selected power state by the peak or average contribution in that
direction. **Sum** uses the signed net average in kW. Battery shading uses mean
charge by default. For daily, weekly, and monthly bins, peak charge
determines and shades the Full state. Daily bins use minimum charge for Empty
and can show both Empty and Full when both thresholds are reached.
Long ranges use larger bins when needed. The title bar shows the bin size
in use. The overview slider pans and zooms through available history. The
finest bin depends on the visible span, with a limit of 10,000 bins.
Battery strips always show state of charge. The timeline estimates
the discharge floor from charge troughs and plateaus that coincide with grid
import and rounds it up to a 5% step. A trough needs at least 30 minutes
of import near the same charge level. The estimate excludes intervals
where the battery is discharging at more than 10 W. When import lasts over an hour and
charge settles at a higher level below full, the timeline can apply the raised
floor back to the start of the import. When there is no confirmed estimate,
the lowest SOC observed in the last 35 days can lower the configured
fallback, rounded up to a 5% step. Battery tooltips show the threshold in
use. Window settings also let you use a fixed threshold.
Use **Show charts** in the header to add mean power and battery charge charts
above the state strips. **Show SOC Min** adds the effective discharge floor
as a solid gray line in the Battery chart.
In window settings, **Compact** places device names beside their state labels.
**Auto** uses that layout in short windows. **Standard** keeps the headings above the strips.

![Grid, battery, PV, and generator states with their corresponding traces](screenshots/views/energy-states.png)

### Cache stats

See how much of the configured memory budget is in use, then scroll through each resolution class and the cached series summaries. Each row shows entry count, size, share of cached bytes, hits, misses, hit rate, evictions, and skipped entries. Data ages describe the samples. Fill ages tell you when the entries entered the cache. **Clear cache** empties the server caches and refreshes the table. The budget is set when starting the server with `--mem-limit`.

![Server cache usage, hit rates, and evictions broken down by resolution](screenshots/views/cache-stats.png)

## `tsdb_extract_from_influxdb.py`

`tsdb_extract_from_influxdb.py` is a read-only migration tool for moving
selected historical measurements from InfluxDB into pvview downsampled TSDB
files.

It reads a TOML config with an `[influxdb]` section and a `[mapping]` section.
Mapping keys are InfluxDB `measurement/field` pairs. Mapping values are target
pvview series names. Empty values discard a source field. Optional target
scaling can be appended with `,*factor` or `,/factor`.

Example:

```toml
[influxdb]
url = "http://192.168.1.14:8086"
database = "housedata"
username = ""
password = ""

[mapping]
"pvdata/inv_p" = "main/inv/power"
"pvdatacum/energy_ac_produced" = "main/inv/yieldtotal,*1000"
"pvdatacum/energy_pv1" = "main/dc1/yieldtotal,*3600000"
"pvdata/unused_field" = ""
```

See
[example_configs/tsdb_extract_from_influxdb.toml](example_configs/tsdb_extract_from_influxdb.toml)
for a larger migration config.

### Migration Commands

Preview the effective mapping and output files without writing:

```bash
uv run python tsdb_extract_from_influxdb.py \
  --config example_configs/tsdb_extract_from_influxdb.toml \
  --data-dir data \
  --day 2026-03-19 \
  --dry-run
```

Extract one UTC day:

```bash
uv run python tsdb_extract_from_influxdb.py \
  --config example_configs/tsdb_extract_from_influxdb.toml \
  --data-dir data \
  --day 2026-03-19
```

Extract a date range by start day and number of days:

```bash
uv run python tsdb_extract_from_influxdb.py \
  --config example_configs/tsdb_extract_from_influxdb.toml \
  --data-dir data \
  --day 2026-03-01 \
  --num-days 31
```

Overwrite existing output files:

```bash
uv run python tsdb_extract_from_influxdb.py \
  --config example_configs/tsdb_extract_from_influxdb.toml \
  --data-dir data \
  --day 2026-03-19 \
  --force
```

When `--day` is omitted, the extractor determines candidate days from the
mapped InfluxDB sources. For controlled migrations, prefer passing `--day` and
`--num-days` explicitly.

The extractor writes downsampled files directly:

```text
dsda_YYYY-MM-DD.1s.tsdb
dsda_YYYY-MM-DD.5s.tsdb
dsda_YYYY-MM-DD.15s.tsdb
dsda_YYYY-MM-DD.1m.tsdb
dsda_YYYY-MM-DD.5m.tsdb
dsda_YYYY-MM-DD.15m.tsdb
dsda_YYYY-MM-DD.1h.tsdb
```

## Development

Run the test suite:

```bash
make test
```

## License

See [LICENSE](LICENSE).
