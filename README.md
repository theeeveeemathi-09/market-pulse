# Market Pulse — private Render deployment

## Render Web Service settings
- Runtime: Node
- Build command: `npm install`
- Start command: `npm start`
- Root directory: leave blank

## Environment variables (Render → Environment)
- `APP_USERNAME`: choose a private login username
- `APP_PASSWORD`: create a long, unique password (do not reuse your email password)
- `TWELVE_DATA_API_KEY`: your Twelve Data API key

Do not put API keys in `index.html` or commit them to GitHub.

## Data notes
The server proxies Twelve Data's quote endpoint so the key stays server-side. The dashboard currently contains historical/snapshot values in several charts and India sections. This starter server exposes `/api/quote/AAPL` etc.; it does not claim those existing charts are live. Provider plan limits, exchange entitlements, symbol coverage and rate limits apply. India NSE/BSE streaming requires a separate eligible provider/API entitlement and is not configured here.

## Security note
This starter uses HTTP Basic Authentication. Use HTTPS (Render provides it), a strong unique password, and keep the GitHub repository private. Browser basic-auth credentials may remain cached by the browser until its session ends.
