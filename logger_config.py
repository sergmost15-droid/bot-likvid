"""
Logging configuration for the Liquidation Monitor
"""
import logging
from config import Config

def setup_logger(name: str = __name__) -> logging.Logger:
    """Setup and configure logger"""
    logging.basicConfig(
        format=Config.LOG_FORMAT,
        level=getattr(logging, Config.LOG_LEVEL.upper())
    )
    
    logger = logging.getLogger(name)
    return logger

# Global logger instance
logger = setup_logger('liquidation_monitor')