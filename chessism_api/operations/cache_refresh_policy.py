"""Operator control for optional read-triggered historical cache rebuilding."""
import os

DISABLED_MESSAGE = 'Automatic cache refresh is disabled for this installation.'


def automatic_cache_refresh_enabled():
    value = os.getenv('CHESSISM_AUTO_CACHE_REFRESH', 'true').lower()
    if value not in ('true', '1', 'yes', 'false', '0', 'no'):
        raise ValueError('CHESSISM_AUTO_CACHE_REFRESH must be true or false')
    return value in ('true', '1', 'yes')
