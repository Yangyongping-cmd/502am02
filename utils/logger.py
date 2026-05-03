"""
日志模块
"""
import logging
import sys
from datetime import datetime
from typing import Optional

from .config import load_config


class StructuredLogger:
    """结构化日志记录器"""
    
    def __init__(self, name: str, log_level: Optional[str] = None):
        self.name = name
        self.config = load_config()
        self.log_level = log_level or self.config.log_level
        self._setup_logger()
    
    def _setup_logger(self):
        """设置日志记录器"""
        self.logger = logging.getLogger(self.name)
        self.logger.setLevel(self._get_log_level(self.log_level))
        
        if not self.logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setLevel(self._get_log_level(self.log_level))
            
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
    
    def _get_log_level(self, level_str: str) -> int:
        """获取日志级别"""
        levels = {
            'DEBUG': logging.DEBUG,
            'INFO': logging.INFO,
            'WARNING': logging.WARNING,
            'ERROR': logging.ERROR,
            'CRITICAL': logging.CRITICAL
        }
        return levels.get(level_str.upper(), logging.INFO)
    
    def log(self, level: str, message: str, **kwargs):
        """记录日志"""
        timestamp = datetime.now().isoformat()
        structured_message = {
            'timestamp': timestamp,
            'level': level.upper(),
            'message': message,
            **kwargs
        }
        
        log_method = getattr(self.logger, level.lower(), self.logger.info)
        log_method(str(structured_message))
    
    def debug(self, message: str, **kwargs):
        self.log('DEBUG', message, **kwargs)
    
    def info(self, message: str, **kwargs):
        self.log('INFO', message, **kwargs)
    
    def warning(self, message: str, **kwargs):
        self.log('WARNING', message, **kwargs)
    
    def error(self, message: str, **kwargs):
        self.log('ERROR', message, **kwargs)
    
    def critical(self, message: str, **kwargs):
        self.log('CRITICAL', message, **kwargs)


def get_logger(name: str) -> StructuredLogger:
    """获取日志记录器"""
    return StructuredLogger(name)
