# PipReplay

Standalone local-first tick replay app. Deploy the repository root to Cloudflare Pages with no build command and no framework preset.

CSV requires a timestamp column and Bid column. Supported timestamp headers include time, date, datetime, timestamp and UTC time. Unix seconds/milliseconds and ISO timestamps are supported. Timestamps without an explicit timezone are treated as UTC.

Timeframes: 1m, 2m, 3m, 5m, 15m, 30m, 1H, 4H, 1D, 1W and 1M. Candles are aggregated directly from sorted original Bid ticks. Replay position is an exact tick timestamp and the active candle never includes ticks after that cursor. New York calendar boundaries account for DST. Imported data is stored locally in IndexedDB.
