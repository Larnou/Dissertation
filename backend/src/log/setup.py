"""
Настройка loguru для всего приложения.
"""

import sys

from loguru import logger
from tqdm.auto import tqdm

LOG_FORMAT = (
    "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
    "<level>{level: <7}</level> | "
    "<level>{message}</level>"
)

_configured = False


def _tqdm_sink(message: str) -> None:
    """
    Пишет строку лога так, чтобы она не слипалась с текущим progress-bar.
    """

    tqdm.write(message, end="", file=sys.stdout)


def setup_logging(level: str = "INFO") -> None:
    """
    Настраивает единый формат loguru для всего проекта.
    """

    global _configured

    normalized_level = level.strip().upper()
    logger.remove()
    logger.add(
        _tqdm_sink,
        level=normalized_level,
        format=LOG_FORMAT,
        colorize=True,
        backtrace=False,
        diagnose=False,
    )
    _configured = True


def ensure_logging() -> None:
    """
    Включает логирование при первом обращении, если его ещё не настраивали.
    """

    if not _configured:
        setup_logging()


def get_logger():
    """
    Возвращает настроенный logger loguru.
    """

    ensure_logging()
    return logger
