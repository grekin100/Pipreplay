# PipReplay

Standalone local-first historical tick chart and replay application. The repository is configured to deploy its root static assets to the Cloudflare Worker named `pipreplay` at `pipreplay.greatkingsley100-613.workers.dev`.

CSV imports require a timestamp column and a Bid column; an Ask column is optional but needed for Ask plotting. Supported timestamps include Unix seconds (fractional seconds supported), Unix milliseconds, ISO timestamps with explicit UTC/offset suffixes, and timezone-less date/time strings. Explicit timestamp offsets are authoritative. A timezone hint in the timestamp header such as `UTC+2` or `GMT-0500` is applied to timezone-less values. If no timezone hint or explicit offset exists, the import dialog's UTC-offset setting is applied (default UTC); set it to match the source export before relying on exact candle boundaries. The detected assumption and out-of-order row count are shown in dataset diagnostics.

Bid and Ask candles are aggregated separately from their respective original tick prices. Blank, malformed, zero, and negative prices are excluded rather than converted into zero-price ticks. Missing Ask observations are excluded only from Ask candles. Out-of-order rows are sorted chronologically with original row order retained for equal timestamps.

Timeframes: 1m, 2m, 3m, 5m, 15m, 30m, 1H, 4H, 1D, 1W and 1M. Calendar candle boundaries use America/New_York with DST-aware conversion; weeks begin Monday. Replay cutoff is applied to original tick timestamps, so the active candle never includes a tick after the selected replay point. Sorted tick streams are cached separately for Bid and Ask to avoid rereading and resorting on every timeframe change.

Imported data is stored locally in IndexedDB. The GitHub Actions validation workflow checks JavaScript syntax, deployment-copy parity, timestamp handling, DST boundaries, replay cutoff, and independent OHLC aggregation expectations for both sides across all supported timeframes.


## Cloudflare Worker deployment

The GitHub Actions validation workflow deploys the root static assets to the `pipreplay` Worker after validation succeeds, when both repository Actions secrets are configured: `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`. Create a Cloudflare API token with Workers Scripts edit permission and add both values under GitHub repository Settings → Secrets and variables → Actions. Until those secrets exist, validation still runs but deployment is skipped. The Worker uses the root `index.html`, `app.js`, `worker.js`, `styles.css`, service worker and manifest; the duplicate `PipReplay/` directory and test files are excluded from uploaded assets.
