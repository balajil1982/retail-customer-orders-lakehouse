
import logging
import time
from functools import wraps


def get_logger(name: str = "RetailLakehouse"):
    """Create a reusable application logger."""
    logger = logging.getLogger(name)

    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
            )
        )
        logger.addHandler(handler)

    logger.setLevel(logging.INFO)
    return logger


def retry(
    max_attempts: int = 3,
    delay_seconds: int = 1
):
    """Retry an operation after an exception."""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            logger = get_logger(func.__module__)

            for attempt in range(1, max_attempts + 1):
                try:
                    logger.info(
                        "Attempt %s of %s for %s",
                        attempt, max_attempts, func.__name__
                    )
                    return func(*args, **kwargs)

                except Exception:
                    logger.exception(
                        "Attempt %s failed for %s",
                        attempt, func.__name__
                    )

                    if attempt == max_attempts:
                        raise

                    time.sleep(delay_seconds)

        return wrapper
    return decorator
