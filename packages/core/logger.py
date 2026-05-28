import logging
import os
import sys
import json
from datetime import datetime

class StructuredFormatter(logging.Formatter):
    def format(self, record):
        log_data = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "service": getattr(record, "service", "unknown"),
            "message": record.getMessage(),
            "module": record.module,
            "line": record.lineno
        }
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_data)

def get_logger(service_name: str) -> logging.Logger:
    """Returns a production-ready configured logger for the specified service."""
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    
    # Avoid duplicate handlers
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        
        # In production, use JSON structured logs, otherwise clean readable formatting
        if os.getenv("ENV") == "production" or os.getenv("RAILWAY_ENVIRONMENT"):
            formatter = StructuredFormatter()
        else:
            formatter = logging.Formatter(
                fmt="%(asctime)s [%(levelname)s] (%(name)s) %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S"
            )
            
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
    return logging.LoggerAdapter(logger, {"service": service_name})
