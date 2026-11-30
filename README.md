# CST8916 Assignment #2 - ShopStream promotion analytics



## YouTube Link: 

https://youtu.be/arSidzy5U3I





## 1. Architecture

One Flask app (Azure App Service `shopstream-web-han00163`) publishes every store

### 1. Action to Event Hubs. Azure Stream Analytics reads that hub once and fans the

stream out three ways: two analytics results to Blob Storage and a copy of the raw
events to a second hub for the recent-event feed.

```mermaid
flowchart LR
    subgraph Browser["Shopper browsers"]
        D["Store - desktop"]
        M["Store - mobile (phone or emulation)"]
    end

    subgraph App["Azure App Service: shopstream-web-han00163 (Flask, 1 instance)"]
        T["POST /track<br/>normalize_event() + device_info()<br/>adds deviceType, browser, os"]
        P["EventHubProducerClient<br/>partition key = user_id"]
        C["EventHubConsumerClient<br/>in-memory event buffer"]
        R["BlobResults reader<br/>(analytics_results.py)"]
        E["GET /api/events"]
        A["GET /api/analytics"]
    end

    subgraph EH["Event Hubs namespace: shopstream-han00163 (Basic)"]
        H1[("Hub: clickstream")]
        H2[("Hub: clickstream-feed")]
    end

    subgraph ASA["Stream Analytics job (analytics.sql)"]
        IN["Input: clickstream-input<br/>TIMESTAMP BY timestamp"]
        Q1["Device traffic<br/>TumblingWindow 10 s<br/>GROUP BY deviceType"]
        Q2["Spike alert<br/>SlidingWindow 10 s<br/>product_click, COUNT >= 3"]
        Q3["Pass-through<br/>SELECT *"]
    end

    subgraph ST["Storage account - private container: shopstream-results"]
        B1[("traffic/{date}/{time}/*.json")]
        B2[("alerts/{date}/{time}/*.json")]
    end

    subgraph Dash["/dashboard (browser, polls Flask)"]
        V1["Device traffic view"]
        V2["Product interest spikes view"]
        V3["Recent-event feed"]
    end

    D -- "store action (e.g. product_click)" --> T
    M -- "store action" --> T
    T --> P
    P -- "send (policy clickstream-lab)" --> H1
    H1 -- "consumer group $Default<br/>(policy asa-listen)" --> IN
    IN --> Q1
    IN --> Q2
    IN --> Q3
    Q1 -- "output: traffic-output (Blob, line-separated JSON)" --> B1
    Q2 -- "output: alert-output (Blob, line-separated JSON)" --> B2
    Q3 -- "output: feed-output (policy asa-send)" --> H2
    H2 -- "consumer group $Default<br/>(policy clickstream-lab)" --> C
    C --> E
    B1 -- "STORAGE_CONNECTION_STR" --> R
    B2 --> R
    R --> A
    E -- "every 2 s" --> V3
    A -- "every 5 s" --> V1
    A -- "every 5 s" --> V2
```

### 2. Tracing one store action

A shopper on a phone opens a product detail:

1. `store.js` sends a `product_click` to `POST /track`. Flask validates it, stamps
   the UTC `timestamp`, and adds `deviceType: mobile`, `browser`, and `os` from the
   request's User-Agent.
2. The producer publishes the event to the **`clickstream`** hub.
3. The Stream Analytics job reads `clickstream` through the **`$Default`** consumer
   group (input alias `clickstream-input`). Because the namespace is Basic, each hub
   has only `$Default`, so the job is the only reader of `clickstream`.
4. The same event goes into all three queries:
   - **Device traffic:** counted in its 10-second tumbling window under `mobile`.
     When the window closes, the row goes to **`traffic-output`** under `traffic/`.
   - **Spike alert:** if two other product clicks fall within the same 10 seconds,
     the sliding window emits an alert to **`alert-output`** under `alerts/`.
   - **Pass-through:** the original event is copied to **`feed-output`**, the
     **`clickstream-feed`** hub.
5. Flask's consumer reads **`clickstream-feed`** through **its** `$Default` group and
   adds the event to the in-memory buffer. The dashboard's **recent-event feed**
   polls `GET /api/events` every 2 seconds.
6. Flask's Blob reader lists recent `traffic/` and `alerts/` files in
   `shopstream-results`, using the server-side `STORAGE_CONNECTION_STR` app setting.
   The **device traffic** and **product interest spikes** views poll
   `GET /api/analytics` every 5 seconds.

| Dashboard view          | Data source                                                  |
| ----------------------- | ------------------------------------------------------------ |
| Recent-event feed       | Hub `clickstream-feed` → Flask consumer → `GET /api/events`  |
| Device traffic          | Job output `traffic-output` → Blob `traffic/` → `GET /api/analytics` |
| Product interest spikes | Job output `alert-output` → Blob `alerts/` → `GET /api/analytics` |





## 2. Reasoning: 

### 1. Enrichment: server-side, from the User-Agent header

`deviceType`, `browser`, and `os` are added in Flask's `POST /track`, not in
`store.js`. `device_info()` in `device.py` reads the request's `User-Agent` header,
and `/track` merges the three fields into the event after `normalize_event()` and
before publishing.

Why the server:

- **Every action is covered with one change.** All store actions (page views,
  product clicks, cart changes, checkout, purchase) go through `/track`, so none
  can be missed.
- **It fits the Week 10 design.** `normalize_event()` builds a new event from
  validated fields, so extra fields sent by the browser would be dropped anyway.
  The server is already the place that decides what an event contains, just as it
  sets prices and the timestamp.
- **The browser cannot skip or fake the fields** in its JSON payload.

Classification rules (checked in this order, because User-Agent strings overlap):

| Field        | Values                                                    | Notes                                                        |
| ------------ | --------------------------------------------------------- | ------------------------------------------------------------ |
| `deviceType` | `tablet`, `mobile`, `desktop`                             | iPad, or Android without "Mobile" → tablet; "Mobi"/iPhone → mobile; Windows/Mac/Linux/ChromeOS → desktop |
| `browser`    | `Edge`, `Opera`, `Firefox`, `Chrome`, `Safari`            | Edge and Opera are checked before Chrome, and Chrome before Safari, because their strings contain those names |
| `os`         | `iOS`, `Android`, `Windows`, `ChromeOS`, `macOS`, `Linux` | iOS and Android are checked first, because their strings mention "Mac OS X" or "Linux" |

Anything that cannot be identified (for example a request from `curl`, or no
User-Agent at all) becomes `unknown`, so the job always groups on a value.

**Limitation:** recent iPads running Safari identify themselves as a Mac by default,
so they are counted as `desktop` / `macOS`. Browser device emulation (Chrome DevTools)
sends a real phone User-Agent, so it is classified as `mobile`.

### 2. Window choices

Both queries use `TIMESTAMP BY [timestamp]`, so windows follow the UTC time Flask
recorded when the action happened, not the time the event arrived at Event Hubs or
the job.

**Device traffic: `TumblingWindow(second, 10)` grouped by `deviceType`.**
The manager wants traffic reported per fixed 10-second period. Tumbling windows are
fixed, back-to-back, and never overlap, so each event is counted exactly once, in
exactly one window. Each output row is one window end, one device type, and a count
of all store events. A device with no events in a window produces no row, which is
how `GROUP BY` behaves by default.

**Spike alert: `SlidingWindow(second, 10)` on `product_click`, `HAVING COUNT(*) >= 3`,
with no `deviceType` grouping.**
The rule is "at least three product clicks within **any** 10 seconds". A tumbling
window only checks fixed blocks (0–10, 10–20, ...), so a burst that crosses a block
boundary is split and missed. A hopping window narrows that gap but still checks
only at fixed hop times. A sliding window is evaluated whenever a click enters or
leaves it, so it checks every 10-second span that ends on a click and catches every
qualifying burst. The alert is store-wide, so clicks from all shoppers and devices
count together. Grouping by device would hide bursts made up of clicks from several
devices.

A side effect: if a burst keeps growing (4, 5 clicks), the sliding window reports
again each time the count changes. The dashboard shows each distinct row.

### 3. Route from Stream Analytics to Flask

**Analytics results: two Blob outputs in one private container.**
The job writes `traffic-output` to `shopstream-results/traffic/{date}/{time}/` and
`alert-output` to `shopstream-results/alerts/{date}/{time}/`, both as line-separated
JSON (one result row per line). Separate paths keep the two result types apart, so
Flask never has to tell them apart.

Flask's `BlobResults` reader (`analytics_results.py`):

- lists only the last 3 UTC hour folders under each prefix
- downloads a blob again only when its ETag changes
- skips a partly written last line until the next read
- caches results for 5 seconds, so dashboard polling does not hit Storage on every
  request

`GET /api/analytics` returns the rows newest first with times formatted in UTC. The
dashboard polls it every 5 seconds.

The storage connection string is the `STORAGE_CONNECTION_STR` app setting. It stays
on the server and is never sent to the browser.

**Recent-event feed: pass-through to a second hub (Basic tier).**
On the Basic tier, each hub has only the `$Default` consumer group. The job must read
`clickstream`, and the Week 10 Flask consumer also read `clickstream` on `$Default`.
Two readers sharing one group would compete: the running job can take over the
partitions and stop the feed. Instead:

- Flask still **publishes** to `clickstream`.
- The job reads `clickstream` (`$Default`) and forwards every original event with
  `SELECT * INTO [feed-output]` to a second hub, **`clickstream-feed`**.
- Flask's consumer **reads** `clickstream-feed` on that hub's own `$Default`
  (app setting `FEED_EVENT_HUB_NAME`).

The pass-through reads from the same `StoreEvents` step as the other queries, because
every reference to an input in one job must use the same `TIMESTAMP BY`. Stream
Analytics may pack several rows into one Event Hubs message, so the consumer accepts
single objects, line-separated rows, and JSON arrays.

**Trade-offs:**

- The feed now depends on the job running and arrives a few seconds later than in
  Week 10.
- Blob output is written in batches, so traffic and alert rows appear about 1–2
  minutes after a window closes.
- On the Standard tier, the second hub would not be needed: the job would get its own
  consumer group and Flask would keep reading `clickstream`.

### 4. The three-click alert in the recording

The recording's product clicks:

| Event | Time (UTC) | Device  |
| ----- | ---------- | ------- |
| e03   | 09:00:08   | mobile  |
| e04   | 09:00:09   | desktop |
| e05   | 09:00:12   | mobile  |
| e07   | 09:00:24   | mobile  |

- **Tumbling windows split the burst.** e03 and e04 fall in the window ending at
  09:00:10 (2 clicks). e05 falls in the window ending at 09:00:20 (1 click). Neither
  window reaches 3, so a fixed-window alert would miss this burst.
- **The sliding window catches it.** When e05 arrives at 09:00:12, the window
  09:00:02–09:00:12 contains e03, e04, and e05, so the job emits **one alert:
  09:00:12, 3 clicks**.
- **It needs both devices.** Mobile alone has only two clicks (e03, e05) in that span,
  which is why the alert is not grouped by device.
- **The count then drops.** At 09:00:18, e03 leaves the window and only two clicks
  remain, so there is no new alert. When e07 arrives at 09:00:24, the window
  09:00:14–09:00:24 contains only e07, so it does not trigger an alert.

The sample test produced exactly this: one row in `alert-output` (09:00:12, 3). The
device traffic rows were desktop 2 / mobile 2 (window ending 09:00:10), desktop 1 /
mobile 1 (09:00:20), and mobile 1 (09:00:30).





## 3. Reproduction steps: 

### 1. Azure resources

Create everything in one dedicated resource group, in one region.

| Resource             | Name used here                | Settings                                                     |
| -------------------- | ----------------------------- | ------------------------------------------------------------ |
| Resource group       | cst8916-assignment2-rg        | Same region as everything below                              |
| Event Hubs namespace |                               | Basic tier                                                   |
| Event hub            | `clickstream`                 | 2 partitions, 1-day retention. Flask publishes here; the job reads it. |
| Event hub            | `clickstream-feed`            | 1 partition, 1-day retention. The job forwards raw events here; Flask's feed reads it. |
| Storage account      | cst8916assignment2            | Standard, LRS, **Allow storage account key access** enabled  |
| Blob container       | `shopstream-results`          | Private                                                      |
| Stream Analytics job | shopstream-analytics-han00163 | Cloud, Standard V2, 1/3 streaming unit                       |
| App Service          | shopstream-web-han00163       | Linux, Python 3.12, Free F1, 1 instance                      |

**Shared access policies**

| Policy            | Rights       | Used by                                                     |
| ----------------- | ------------ | ----------------------------------------------------------- |
| `clickstream-lab` | Send, Listen | Flask: publishes to `clickstream`, reads `clickstream-feed` |
| `asa-listen`      | Listen       | Job input                                                   |
| `asa-send`        | Send         | Job output `feed-output`                                    |

These are namespace-level policies, so one connection string works for both hubs.


### 2. Stream Analytics job

**Input:**

| Alias               | Type      | Settings                                                     |
| ------------------- | --------- | ------------------------------------------------------------ |
| `clickstream-input` | Event Hub | Hub `clickstream`, consumer group `$Default`, policy `asa-listen`, JSON, UTF-8 |

**Outputs:**

| Alias            | Type         | Settings                                                     |
| ---------------- | ------------ | ------------------------------------------------------------ |
| `traffic-output` | Blob storage | Container `shopstream-results`, path `traffic/{date}/{time}`, date `YYYY/MM/DD`, time `HH`, JSON, **Line separated** |
| `alert-output`   | Blob storage | Container `shopstream-results`, path `alerts/{date}/{time}`, date `YYYY/MM/DD`, time `HH`, JSON, **Line separated** |
| `feed-output`    | Event Hub    | Hub `clickstream-feed`, policy `asa-send`, JSON, **Line separated**, no partition key column |

For both Blob outputs, set Minimum rows to 1 and Maximum time to 1 minute, if the
portal shows these fields. Use **Test connection** on the input and all three outputs.

**Query:** Refer to code in GitHub.

**Job topology → Query** and save.

**Test against the recording** (job **stopped**):

1. In the query editor, select `clickstream-input` → **Upload sample input** →
   `sample/shopstream-promotion.json` from the assignment repository.
2. Select **Test query**.

Expected results:

| Output           | Rows                                                         |
| ---------------- | ------------------------------------------------------------ |
| `traffic-output` | 09:00:10 desktop 2, mobile 2 · 09:00:20 desktop 1, mobile 1 · 09:00:30 mobile 1 |
| `alert-output`   | One row: 09:00:12, 3 clicks                                  |
| `feed-output`    | All 7 events                                                 |

### 3. App settings

The app reads all configuration from environment variables.

| Name                             | Value                |
| -------------------------------- | -------------------- |
| `EVENT_HUB_CONNECTION_STR`       | ***                  |
| `EVENT_HUB_NAME`                 | `clickstream`        |
| `FEED_EVENT_HUB_NAME`            | `clickstream-feed`   |
| `FEED_EVENT_HUB_CONNECTION_STR`  | ***                  |
| `STORAGE_CONNECTION_STR`         | ***                  |
| `RESULTS_CONTAINER`              | `shopstream-results` |
| `SCM_DO_BUILD_DURING_DEPLOYMENT` | `true`               |

Where to copy the values:

- **Event Hubs:** namespace → Shared access policies → `clickstream-lab` →
  Connection string–primary key.
- **Storage:** storage account → Security + networking → Access keys → Connection
  string.

### 4. Run locally (optional)

Windows PowerShell, from the repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

$env:EVENT_HUB_CONNECTION_STR = "***"
$env:EVENT_HUB_NAME = "clickstream"
$env:FEED_EVENT_HUB_NAME = "clickstream-feed"
$env:STORAGE_CONNECTION_STR = "***"
$env:RESULTS_CONTAINER = "shopstream-results"
python app.py
```

Open `http://localhost:8000` for the store and `http://localhost:8000/dashboard` for
the dashboard.

### 5. Deploy to Azure App Service

1. Create the web app: Publish **Code**, Runtime **Python 3.12**, OS **Linux**, plan
   **Free F1**, in `cst8916-assignment2-rg`.
2. Go to **Settings → Environment variables → App settings**, add every setting from
   section 3, and select **Apply**. Leave the **Startup command** blank: App Service
   runs `app:app` with Gunicorn. Keep **one instance**, because the event buffer is
   in memory.
3. Go to **Deployment Center → GitHub**, choose this repository and branch `main`, and
   save. Wait for the GitHub Actions run to succeed. Later pushes to `main` redeploy
   automatically. Changing app settings only restarts the app; it does not need a
   new build.
4. Check: `https://<webapp>.azurewebsites.net/health` reports the consumer as
   receiving, and `/api/analytics` returns `"configured": true`.

### 6. Trigger a live spike

1. Open the job → **Overview → Start** → output start time **Now**. Wait for
   **Running**. While the job is stopped, the feed hub gets no events.
2. Open `https://<webapp>.azurewebsites.net/dashboard` in one window.
3. Open the store in a second window (desktop). In a third window, press F12, then
   **Ctrl+Shift+M**, pick a phone such as Pixel 7, and **refresh** so the mobile
   User-Agent applies.
4. Browse in both store windows, then **open three product details within 10
   seconds** (three `product_click` events, from one or both windows).
5. Watch the dashboard:
   - The **recent-event feed** shows the events, with `desktop / Chrome / Windows` or
     `mobile / …`, within a few seconds.
   - **Device traffic** shows rows for each 10-second window after about 1–2 minutes,
     once windows close and Blob output is written.
   - **Product interest spikes** shows a row such as `<date> <hh:mm:ss> UTC | 3`.
6. Match the alert with the job's output: storage account → Containers →
   `shopstream-results` → `alerts/YYYY/MM/DD/HH/` (UTC hour) → open the `.json` file.
   One line has the same `alert_time` and `click_count`, for example
   `{"alert_time":"<date>T<hh:mm:ss>.0000000Z","click_count":3}`.
7. **Stop the job** when finished. It is billed while running.









