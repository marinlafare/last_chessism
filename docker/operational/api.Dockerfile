# Exact accepted local dependency image; verify its ID before building.
# sha256:ba1c705b2daf726ab8c6b4036f945413585fb657590933e2673e0424970721be
# A fresh dependency install currently cannot obtain the pinned pglast==5.9.
FROM chessism-v1-local-api-base:accepted-20261211
WORKDIR /app
COPY main.py constants.py worker.py ./
COPY chessism_api/ ./chessism_api
COPY stockfish-batch-worker/stockfish_core/ ./stockfish_core
