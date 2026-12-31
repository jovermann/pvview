# TSDB server REST API

The Rust `tsdb_server` serves the dashboard and a same-origin JSON API
on port 8080 by default, with no `/api` prefix. The current API version
is **24**. The dashboard checks that `GET /health` reports exactly that
integer before proceeding.

The server checks `--data-dir2` for missing TSDB files when a fallback
directory is configured. Configuration JSON is always read from and written
to the primary data directory. `--mem-limit` bounds retained caches in MiB.
In-flight reads and responses can temporarily use additional memory.

## Active API

| Method and path | Dashboard use |
| --- | --- |
| `GET /health` | Startup version check |
| `GET /series` | Series picker and MQTT log catalog |
| `GET /events` | Charts and MQTT logs, with both single-series and batch requests |
| `GET /daily-profile` | Circular chart averages by local time of day |
| `POST /energy-balance` | Directional power integrals for Energy balance |
| `GET /stats` | Current and maximum values for stat widgets |
| `GET /cache-stats` and `DELETE /cache-stats` | Inspect and clear the Rust server caches |
| `GET /virtual-series` and `PUT /virtual-series` | Load and save derived series and unit overrides |
| `GET /dashboards` | List saved dashboard names |
| `GET /dashboards/{name}` and `PUT /dashboards/{name}` | Load and save a dashboard |
| `POST /dashboards/{name}/rename` | Rename a dashboard |
| `DELETE /dashboards/{name}` | Delete a dashboard |
| `GET /settings` and `PUT /settings` | Load and save dashboard preferences |

Successful JSON responses use status 200, UTF-8 and `Cache-Control: no-store`.
PUT and POST read a UTF-8 JSON object with a positive `Content-Length`.
Errors use `{"error":{"code":"bad_request","message":"..."}}`, with status
400 for invalid input, 404 (`not_found`) for missing dashboards or unknown
routes, 409 (`conflict`) for rename collisions, and 500 (`io_error` or
`internal_error`) for server failures. In GET, parse exceptions derived
from `ValueError` are caught by the 400 handler.

Query strings use normal URL encoding. Blank parameters are discarded.
Scalar parameters use their first value. The `series` parameter in events
and stats can be repeated and keeps request order. Time ranges have
inclusive millisecond bounds and require `end >= start`. Input timestamps
can be integer epoch seconds (absolute magnitude below 10,000,000,000),
integer epoch milliseconds at or above that magnitude, or ISO datetime
strings. A missing timezone means UTC. Responses use Unix milliseconds.

### Health

```json
{"ok":true,"apiVersion":24,"serverVersion":"tsdb_server api-v24"}
```

### Series catalog

`GET /series?start=...&end=...&prefix=...` accepts three optional parameters.
The defaults are epoch zero, current UTC time and no prefix filter. The
response contains the resolved `start` and `end`, `files` (an array of
basenames) and `series` (sorted unique names).

Discovery works per UTC day and file family. It prefers the matching
`1h` file, then the daily raw file. If a family has no candidate in the
range, discovery scans its recognized catalog filenames across the data
directories. Discovery lists series from the selected files without
filtering individual timestamps. A supplied prefix is trimmed and matched
case-sensitively against the start of the API series name. The special
`mqttlog` or `mqttlog/` search considers only MQTT log files. Other
searches also include configured virtual series that match the prefix.

API names for exploratory MQTT topics are `mqttlog/{topic}`. The catalog
also exposes `mqttlog/{topic}/{field}` when it sees a numeric
`temperature_C`, `humidity` or `rssi` field in a JSON object in that topic.
Booleans and numeric strings do not qualify. The server discovers the
fields from the catalog files and reads their time histories from the
raw MQTT log.

### Events

`GET /events?series=...&start=...&end=...&minPoints=...&granularity=...`
requires one or more `series`, both bounds and a positive integer
`minPoints`. Optional `granularity` accepts `auto` (default), `raw`, `1s`,
`5s`, `15s`, `1m`, `5m`, `15m`, or `1h`, case-insensitively. Automatic
selection uses the coarsest supported bucket for which
`ceil((end - start + 1) / bucketMs) >= minPoints`, or raw mode if none
qualifies. Sparse inputs and boundary filtering can yield fewer points.

A single-series result has the following shape.

```json
{
  "series":"solar/power",
  "start":1767225600000,
  "end":1767225604999,
  "requestedMinPoints":1,
  "requestedGranularity":"5s",
  "returnedPoints":1,
  "downsampled":true,
  "files":["dsda_2026-01-01.5s.tsdb"],
  "decimalPlaces":2,
  "granularityMs":5000,
  "points":[{"timestamp":1767225602500,"start":1767225600000,"end":1767225604999,"min":10,"avg":12.5,"max":15}]
}
```

- `files` lists deduplicated source basenames. An unknown series can return
  200 with an empty `points` array. `returnedPoints` equals its length.
- Scalar points have `timestamp` and `value`, where the value can be numeric
  or a string. This is also the shape for stored 1-second scalar buckets.
  Aggregate points have `timestamp`, inclusive bucket `start` and `end`,
  and `min`, `avg` and `max`. They may have a `count` when computed from
  events or virtual operands. Stored aggregate files carry no sample
  counts. Points are sorted by `timestamp`.
- `decimalPlaces` is optional and usually reflects the maximum available
  numeric precision across days. `granularityMs` is present when
  `downsampled` is true. When a bucket size was selected and nonnumeric
  points were returned, the response includes `note` explaining that the
  series could not be aggregated as numbers.

With repeated `series`, the result is
`{start, end, requestedMinPoints, requestedGranularity, requestedSeries, events}`.
`requestedSeries` echoes the names and `events` contains one single-series
result per requested occurrence, in the same order.

The server resolves virtual series before regular main-stream series. It
looks up dated files by basename, checking the primary directory and then
the optional fallback directory. In bucketed mode a matching downsample
file takes precedence over the raw file. With only raw files it computes
buckets on demand, aligned to UTC midnight and timestamped at their
centers. Past days can aggregate just the raw events in the requested
range. Today's raw-file aggregation and stored buckets can include events
outside the range if the bucket center is inside it. For today's raw file,
a bucket closes when the file timestamp enters a later bucket. String
values use scalar points. A raw main-stream query with no matching events for a day
can use that day's `dsda_*.1s.tsdb`; its response can therefore report
`downsampled: true` and `granularityMs: 1000`. Synthetic MQTT JSON fields
are extracted from raw values, then optionally bucketed. Their output
precision is three decimals.

### Daily averages by time of day

`GET /daily-profile` takes inclusive `start` and `end`, one or more
`series` parameters, and `granularity=15m` or `granularity=1h`. The dashboard
uses `start=0` for all available history. Each optional `offset=time:minutes`
sets the number of minutes east of UTC from that timestamp onward. Supply
the initial offset and repeat at each local clock change. UTC is the default.

The response contains `profiles` in request order. Each entry has `series`,
`decimalPlaces` and `averages`, an array of 96 or 24 numbers starting at
local midnight. Each observed interval contributes its mean once to the
slot containing its center. Empty slots are `null`. During a clock change,
both occurrences of a repeated interval contribute and skipped intervals
leave gaps for that day.

For an annual profile, use `granularity=day`. Each series returns 365 means
ordered from January 1 to December 31. Each observed local date contributes
one daily mean from hourly readings. February 29 is omitted.

### Energy balance

`POST /energy-balance` accepts a JSON object with `series` (1–16
power-series names), `boundaries` (2–4001 strictly increasing Unix
millisecond timestamps), and an optional `sourceResolution` (`1s` by default,
`5s`, `15s`, `1m`, `5m`, `15m`, or `1h`). Consecutive boundaries define half-open intervals.
The dashboard supplies the boundaries in the browser's local calendar.

The response echoes `sourceResolution` and returns
`series: [{"series":"name","bins":[...]}]`. Each bin
contains `positive`, `negative`, and `coveredMs`. The two directional
integrals are nonnegative, in the source series' power unit × hours,
so W inputs yield Wh. The dashboard applies the configured units and
meter signs and converts to kWh or interval-average kW. Archived
one-second slots have fixed duration. For sparse live inputs, the server
holds a one-second average until the next sample for up to 60 seconds.
Missing or future intervals contribute no covered time.

The dashboard resolves Auto from the bar interval before sending the
request. The server uses stored averages when available and computes
averages for live readings. Older archives can supply one-second averages
when the requested level is missing. Opposite flows within a source bin
can cancel each other before directional totals are calculated.

### Stats

`GET /stats?series=...&start=...&end=...&minPoints=...` requires at least one
`series` and both bounds. `minPoints` is a positive integer and defaults to
10. The response always uses the batch shape, including for one series.

```json
{
  "start":1767225600000,
  "end":1767225604999,
  "requestedMinPoints":10,
  "requestedSeries":["solar/power"],
  "requestedValues":2,
  "cachedValues":0,
  "stats":[{"series":"solar/power","currentValue":12.5,"maxValue":15,"decimalPlaces":2}]
}
```

The server omits series without a numeric summary. For scalar data,
`currentValue` is the latest value and `maxValue` is the maximum. For
downsampled aggregate data it takes the latest average and the maximum
of the bucket maxima, with scalar values used where applicable. The
precision defaults to three in the stats handler, including when the
source precision is zero. A cached event summary is reused for matching
series and exact bounds, regardless of `minPoints`; otherwise stats
queries events using automatic granularity. The counters count two
values per requested series and two per cache hit, respectively.

### Cache stats

`GET /cache-stats` reports the shared file and series-summary caches.
`DELETE /cache-stats` clears both and resets their counters. It returns an
empty snapshot using the same schema. The configured budgets stay in effect.

The response contains `sampledAtMs`, `budgetBytes`, `fileBudgetBytes`,
`summaryBudgetBytes`, `usedBytes`, `entries`, global `activity`, file
`classes`, and `summaries`. Each class has a `class` label (`raw`, `1s`,
`5s`, `15s`, `1m`, `5m`, `15m`, or `1h`). Both the class rows and
`summaries` include `entries`, estimated `usedBytes`, `oldestTimestampMs`,
and `newestTimestampMs`. The time bounds are actual cached sample
timestamps, or null when no samples are represented. The response and each
row also include `oldestFilledAtMs` and `newestFilledAtMs`, the earliest
and latest insertion times of entries still in the cache. A replacement
sets a new insertion time. Hits leave it intact. Empty rows return null
for both fill timestamps.

The global and per-row counters are `hits`, `misses`, `evictions`, and
`skipped`. Misses include stale entries. Evictions count removals to stay
within budget, and skipped insertions count entries that did not fit.
The accounting covers retained entries. Temporary request data and the
server's other allocations are outside this budget.

### Dashboards and settings

URL-encode dashboard names in paths. The server decodes and trims names.
Names must be nonempty and contain no `/`. The case-sensitive name
`Default` is reserved for the synthesized dashboard.

| Request | Body | Response |
| --- | --- | --- |
| `GET /dashboards` | | `{dashboards: [name, ...]}`, sorted |
| `GET /dashboards/{name}` | | `{name, dashboard}` |
| `PUT /dashboards/{name}` | `{dashboard: {...}}` | `{ok: true, name}` |
| `POST /dashboards/{name}/rename` | `{newName: "..."}` | `{ok: true, oldName, newName}` |
| `DELETE /dashboards/{name}` | | `{ok: true, name, deleted: true}` |
| `GET /settings` | | `{settings: {...}}` |
| `PUT /settings` | `{settings: {...}}` | `{ok: true}` |

Dashboard PUT creates or replaces the whole named object. Settings PUT
replaces the whole settings object. The server stores these objects
without interpreting their inner fields. Rename requires an existing
source and allows the same name as a no-op. GET or DELETE of an absent
dashboard, and rename from an absent dashboard, produce 404. Missing
settings return an empty object.

### Virtual series and unit overrides

`GET /virtual-series` returns the following object. PUT accepts the same
shape and replaces all three fields, with omitted fields defaulting to
10000 and empty arrays.

```json
{
  "alignWindowMs":10000,
  "virtualSeries":[{"name":"solar/net","left":"solar/production","leftScaling":"*1","op":"-","right":"solar/load"}],
  "unitOverrides":[{"suffix":"power","unit":"kW","scale":1000,"scaleOp":"/","decimals":2,"axisKey":"power"}]
}
```

- `alignWindowMs` is a nonnegative integer. Virtual definitions are
  evaluated in stored order, with earlier definitions available as
  operands. Names are trimmed, nonempty and unique.
- `left` and `right` identify series or finite numeric constants written
  as strings. Operators are `+`, `-`, `*`, `/`, `today`, and `yesterday`.
  Only the two day operators allow an empty or omitted `right`.
  `leftScaling` defaults to `*1`. It can also multiply or divide by
  1000, 3600, 1000000, 3600000, 1000000000 or 3600000000 using the operator
  followed by the decimal integer without separators.
- For two series, use the left timestamp and match the nearest numeric
  right point inside the alignment window, preferring the earlier
  timestamp on ties and using zero for a missing match. Arithmetic applies
  to averages and evaluates all four pairs of min/max endpoints for the
  resulting extrema. Invalid and nonfinite averages are skipped.
  A constant uses the other operand's timestamps. Two constants emit no
  points. The `today` operator subtracts the first minimum per local day
  and clamps to zero. `yesterday` emits the difference between the first
  minima of the current and previous local days when both are available.
  The operators extend UTC file lookup to day boundaries before the final
  range filter. Derived points can use the aggregate shape even for raw
  requests.
- Each override needs a nonempty `suffix` (trimmed and stripped of outer
  slashes), unique case-insensitively, and integer `decimals` in 0–6.
  `scale` defaults to 1 and must be positive. `scaleOp` is `*` (default)
  or `/`. `unit` and `axisKey` default to empty strings. The dashboard
  applies these display rules.

Successful PUT returns `{ok: true, count, unitOverrideCount, alignWindowMs}`.
Invalid items or duplicates produce 400. These configurations, dashboards
and settings are persisted as UTF-8 JSON in `virtual_series.json`,
`dashboards.json`, and `settings.json` in the primary data directory.
The virtual-series file uses the GET response shape. Dashboard storage
wraps a map from names to objects in `{"dashboards": {...}}`. Settings
storage uses the same wrapper as the GET response. The server writes
each file to a sibling temporary file and replaces the target.
Readers also accept unwrapped dashboard and settings objects. The
virtual-series reader accepts a bare definitions array or the old
`decimalOverrides` key.

See [TimeSeriesDbFileFormat.md](TimeSeriesDbFileFormat.md) for the binary
TSDB files.

## Legacy and compatibility behavior

Every JSON resource route above has a caller in
[dashboard_ui/app.js](dashboard_ui/app.js). There are no separate legacy
JSON resource endpoints. Current compatibility behaviors outside the
dashboard's request contract include the following.

- Dashboard and settings PUT also accept the unwrapped object.
- Virtual-series PUT also accepts `decimalOverrides` for `unitOverrides`,
  `scaling` for `leftScaling`, and override `op` for `scaleOp`.
- File lookup also recognizes undated `data.tsdb` and `mqttlog.tsdb`
  for old datasets. This is a storage fallback.
- `OPTIONS` on any path returns 204 with no body and a preflight max-age
  of 600 seconds. It advertises origin `*`, methods
  `GET, PUT, POST, DELETE, OPTIONS` and request header `Content-Type`.
  JSON responses also advertise those CORS permissions. The bundled
  dashboard uses same-origin requests and does not require CORS preflight.

The server also serves the UI when a UI directory is configured.
`GET /` and `GET /index.html` serve its entry page, and
`GET /static/{path}` serves assets such as `app.js` and `styles.css`.
Static responses use the inferred MIME type and `Cache-Control: no-store`.
These routes provide the dashboard itself.
