# HOSE Quant Research Platform

A real-time research system for the Vietnamese stock market (HOSE): it ingests live market data, engineers features, trains and evaluates ML price-direction models, runs those models against a paper-trading engine, and exposes an LLM-based assistant that explains what the system sees — without ever putting real capital at risk.

This is a solo, ongoing side project. It is not a "prompt an LLM to build a trading bot" toy — every non-trivial component below exists because an earlier, simpler version of it broke or produced misleading results, and the fix required understanding *why*, not just writing code that ran.

## Why this exists

Most personal ML projects stop at "train a model, print accuracy." That number is close to useless for trading: a model can be 55% accurate and still lose money if it's confidently wrong on the trades that matter. This project is built around the parts that are actually hard — evaluation methodology, failure handling, and knowing what the system is *not* allowed to do — rather than the part that's easy to fake (a model that "looks like" it works).

## Architecture

```
DNSE (real-time WS) ─┐
vnstock / yfinance ──┼─► ingestion ──► Redis Streams ──► feature-consumer ──► TimescaleDB
news sources ─────────┘                                        │
                                                                 ▼
                                                        model/inference (LightGBM)
                                                                 │
                                                                 ▼
                                                     paper-trading-engine (simulated fills)
                                                                 │
                          FastAPI backend ◄─────────────────────┘
                                │
                    ┌───────────┴────────────┐
              REST/WebSocket API      Claude-based chat assistant
                                (read-only, DB-grounded tools only)
                                │
                        React + TypeScript frontend
```

16 services in total (ingestion, intraday ingestion, DNSE ingestion, two feature-consumers, two inference services, two paper-trading engines at different horizons, bar/news persisters, scheduler, backend, frontend, Redis, TimescaleDB), orchestrated with Docker Compose.

## Engineering decisions that matter more than the model

**LightGBM over deep learning.** The feature set is tabular (technical indicators, calendar effects, corporate actions, relative strength) — exactly the regime where gradient-boosted trees outperform neural nets, train in minutes instead of hours, and stay interpretable enough to debug when a prediction looks wrong.

**Champion/challenger evaluation, not "deploy the newest model."** Every retrain produces a *challenger*. It only replaces the current *champion* if it beats it on held-out evaluation — see `model/training/challenger_eval.py` and `model/registry/`. Blindly retraining and redeploying on a schedule is how quant systems quietly degrade; this is the guardrail against that.

**The LLM assistant is not allowed to guess.** `backend/app/api/chat.py` restricts the "general" chat mode to read-only tools that query `predictions_log` / `bars` / `company_info` / `news` from the same database as the rest of the app — deliberately no live web search, so it cannot fabricate a number it can't otherwise back up. The system prompt is explicit that the assistant's job is decision *support*, not directive advice: it is told never to say "buy now" as a command, only to lay out data, probabilities, and risk. For a financial tool, that's a product-safety decision, not a prompt-engineering flourish.

**Adapting when the plan doesn't survive contact with reality.** The chat feature was designed around AWS Bedrock; the AWS account turned out not to have Bedrock model entitlement (a 403 the AWS docs don't fully explain). Rather than block on a support ticket, the code falls back to calling the Anthropic API directly for one mode, and — because the free-tier OpenAI-compatible router used for the "trading advisor" persona doesn't reliably support function calling — that mode fetches the data it needs *before* the LLM call instead of trusting the model to call tools correctly. Both decisions, and the reasoning behind them, are documented inline in `chat.py` rather than left as a mystery for the next reader.

**Paper trading before anything real.** The paper-trading engine (`paper_trading/engine.py`) simulates fills against live prices so strategies can be validated over time with zero capital risk before any decision about real deployment is made.

## Stack

- **Ingestion:** Python, WebSockets, DNSE LightSpeed API, vnstock, yfinance
- **Streaming / storage:** Redis Streams, TimescaleDB (PostgreSQL)
- **ML:** LightGBM, scikit-learn, a custom feature pipeline and model registry
- **Backend:** FastAPI, WebSocket streaming to the frontend
- **LLM:** Claude Opus 4.8 via the Anthropic Tool Runner, with a deliberately restricted toolset
- **Frontend:** React 19, TypeScript, Vite, lightweight-charts
- **Infra:** Docker Compose (16 services), scheduled jobs for retraining and corporate-action updates

## Status

Active development, running as a personal research project — not a production trading system, and not investment advice. Data source can be switched between historical replay and real-time broker feeds via `DATA_SOURCE` in `.env`.
