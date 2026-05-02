# Binance Spot Crypto Sniper Bot

Safe defaults:
- `BINANCE_TESTNET=true`
- `DRY_RUN=true`
- Spot only. No futures/leverage.
- Crypto runs 24/7, so `/market-status` always returns open.

## Render build command
```bash
pip install -r backend/requirements.txt
```

## Render start command
```bash
uvicorn backend.main:app --host 0.0.0.0 --port $PORT
```

## Required environment variables
```text
DASHBOARD_API_KEY=your_dashboard_password
BINANCE_API_KEY=your_binance_or_testnet_key
BINANCE_API_SECRET=your_binance_or_testnet_secret
BINANCE_TESTNET=true
DRY_RUN=true
```

Keep `DRY_RUN=true` until you are happy with behaviour. To place real/testnet exchange orders, set `DRY_RUN=false`.

## Useful endpoints
- `GET /status`
- `GET /quick-status`
- `GET /market-status`
- `POST /pause`
- `POST /resume`
- `POST /manual-buy`
- `POST /sell/BTC-USDT`  (use dash instead of slash in URL)
- `POST /emergency-sell`

All POST trading/control endpoints require header:
```text
x-api-key: your_dashboard_password
```

## Suggested first universe
```text
BTC/USDT, ETH/USDT, SOL/USDT, BNB/USDT, XRP/USDT, ADA/USDT, AVAX/USDT, LINK/USDT
```
