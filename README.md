# Solana Dream Engine V14 — Deep Wallet Tracker

This version fixes the wallet watcher. It pages wallet signatures, backfills recent history, parses each transaction, detects SWAP_IN / SWAP_OUT from token balance deltas, enriches token mints through DexScreener, and can dry-run or execute tiny copy buys.

Important: public Solana RPC can still 429. Use a dedicated RPC for faster tracking.

Key env:
WALLET_WATCH_ENABLED=true
WATCH_WALLETS=wallet1,wallet2
WATCH_POLL_SECONDS=12
WALLET_SIGNATURE_LIMIT=50
WALLET_MAX_PAGES=3
WALLET_MAX_TX_PER_POLL=60
WALLET_BACKFILL_ON_BOOT=true
WALLET_BACKFILL_SIGNATURES=25
RPC_TX_DELAY_MS=250
RPC_BACKOFF_MS=120000

Safe micro mode:
DRY_RUN=true
AUTO_TRADING_ENABLED=true
MAX_TRADE_SOL=0.0004
RESERVE_SOL=0.005
