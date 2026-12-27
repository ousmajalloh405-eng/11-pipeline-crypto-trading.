# Crypto Data Pipeline

A data pipeline that collects 1-minute prices for 50 cryptocurrencies from Binance and market metrics from CoinGecko. Airflow runs it, PostgreSQL and Parquet store the data, and a FastAPI service exposes it for backtesting.

## Problem

Backtesting needs reliable prices, minute by minute, over a long history. One-off scripts fail silently, leave gaps and create duplicates. This pipeline retries, never stores the same candle twice, detects its own gaps and reports its own health.

## Architecture

```mermaid
flowchart LR
    A[Binance API<br/>1-minute candles] --> B1
    C[CoinGecko API<br/>market and social] --> B3
    C --> B4
    subgraph B[Airflow]
      direction TB
      B1[Prices<br/>every minute] --> B2[Quality check]
      B3[Market data<br/>every 5 minutes]
      B4[Social metrics<br/>daily]
      B5[Hourly aggregation]
      B6[Parquet export<br/>daily]
      B7[Backfill<br/>manual]
    end
    B --> D[(PostgreSQL)]
    B6 --> E[(Parquet<br/>by date and symbol)]
    D --> F[FastAPI]
```

## Technologies

Python, Airflow, PostgreSQL 16, Parquet, pandas, FastAPI, Docker Compose, pytest, GitHub Actions

## Design choices

- **No duplicates.** The primary key `(symbol, open_time)` with `ON CONFLICT DO NOTHING` makes every run safe to repeat.
- **Self-healing.** Each run fetches overlapping candles, so a short outage is filled by the next one.
- **Closed candles only.** A candle still in progress is ignored, because its closing price can change.
- **Failure isolation.** If one asset fails, the others are saved and the run is marked `partial`.
- **Quality gate.** The check fails when data is more than 5 minutes old or more than 5% of the minutes are missing.
- **No Spark.** At about 72,000 rows a day, PostgreSQL and pandas are enough.

## Installation

You need Docker with Compose, and Make.

```bash
git clone https://github.com/ousmajalloh405-eng/11-pipeline-crypto-trading..git crypto-pipeline
cd crypto-pipeline
make init               # creates .env: change the passwords before the first start
make up                 # builds and starts everything
make backfill DAYS=7    # loads 7 days of history
```

| Service | Address |
|---|---|
| Airflow | http://localhost:8081 |
| API documentation | http://localhost:8000/docs |

If Binance is blocked in your country, `.env.example` gives an alternative address.

## API

| Route | Returns |
|---|---|
| `GET /health` | Service health |
| `GET /assets` | Tracked assets |
| `GET /klines/{symbol}` | Price history |
| `GET /prices/latest` | Latest price of every asset |
| `GET /prices/{symbol}/latest` | Latest price of one asset |
| `GET /market/latest` | Latest market snapshot |
| `GET /social/{symbol}` | Social metrics |
| `GET /pipeline/status` | Status of recent runs |

## Tests

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
CRYPTO_TEST_DATABASE_URL=postgresql://USER:PASSWORD@localhost:5432/crypto_test python -m pytest -v
```

The 33 tests pass with a PostgreSQL 16 test database. Without one, the 22 tests that need it are skipped.

## Project structure

```
dags/                  Airflow schedules
src/crypto_pipeline/   API clients, ingestion, quality, transformation, REST API
sql/                   database schema
config/coins.yaml      the 50 tracked assets
tests/                 automated tests
docs/                  detailed guide in French
```

## Limitations

- Built to run locally with Docker. It is not deployed on a server.
- Depends on the limits of the Binance and CoinGecko APIs.
- The data is for learning and backtesting, not for trading decisions.

## Credits

Project 11 of [pimp-your-portfolio](https://github.com/gpenessot/pimp-your-portfolio), by Gaël Penessot.

## Author

Ousmane Diallo: [LinkedIn](https://www.linkedin.com/in/ousmane-diallo-b8a2b83b9/) | [GitHub](https://github.com/ousmajalloh405-eng)
