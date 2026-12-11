# Reuse the verified PostgreSQL 15 / Python worker dependencies from Stage 1.
# sha256:de8cb01ecfc6059d896ff1866ebbb2a886d7fa87920607b52158371789d1d5dc
FROM chessism-v1-local-backup:stage1-71daca4
WORKDIR /app
COPY main.py constants.py worker.py ./
COPY chessism_api/ ./chessism_api
COPY stockfish-batch-worker/stockfish_core/ ./stockfish_core
