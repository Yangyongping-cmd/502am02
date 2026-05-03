"""
熔断器机制模块 - 用于WASM/Rust后端的故障隔离
"""
import asyncio
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, TypeVar, Union
from uuid import uuid4

from utils.config import CircuitBreakerConfig, CircuitBreakerState, ExecutionBackend
from utils.logger import get_logger

T = TypeVar('T')


class CircuitBreakerError(Exception):
    """熔断器错误"""
    pass


class CircuitOpenError(CircuitBreakerError):
    """熔断器打开错误"""
    pass


@dataclass
class CircuitBreakerMetrics:
    """熔断器指标"""
    circuit_id: str
    backend: str
    
    total_requests: int = 0
    success_count: int = 0
    failure_count: int = 0
    timeout_count: int = 0
    
    last_failure_time: Optional[float] = None
    last_success_time: Optional[float] = None
    
    state_transitions: int = 0
    current_state: str = "closed"
    
    half_open_success_count: int = 0
    half_open_failure_count: int = 0
    
    consecutive_failures: int = 0
    max_consecutive_failures: int = 0


@dataclass
class FallbackResult:
    """降级结果"""
    success: bool = False
    result: Optional[Any] = None
    error_message: Optional[str] = None
    fallback_used: bool = False
    fallback_source: Optional[str] = None


class BaseCircuitBreaker(ABC):
    """基础熔断器抽象类"""
    
    @abstractmethod
    async def execute(self, func: Callable[..., T], *args, **kwargs) -> T:
        """执行受保护的函数"""
        pass
    
    @abstractmethod
    def get_state(self) -> CircuitBreakerState:
        """获取当前状态"""
        pass
    
    @abstractmethod
    def get_metrics(self) -> CircuitBreakerMetrics:
        """获取指标"""
        pass


class AsyncCircuitBreaker(BaseCircuitBreaker):
    """异步熔断器"""
    
    def __init__(self,
                 circuit_id: str,
                 backend: ExecutionBackend,
                 config: CircuitBreakerConfig,
                 fallback_handler: Optional[Callable[..., Any]] = None,
                 logger_name: Optional[str] = None):
        self.circuit_id = circuit_id
        self.backend = backend
        self.config = config
        self.fallback_handler = fallback_handler
        
        self.logger = get_logger(logger_name or f"CircuitBreaker_{circuit_id}")
        
        self._state: CircuitBreakerState = CircuitBreakerState.CLOSED
        self._metrics = CircuitBreakerMetrics(
            circuit_id=circuit_id,
            backend=backend.value,
            current_state="closed"
        )
        
        self._open_time: Optional[float] = None
        self._half_open_attempts: int = 0
        
        self._lock = asyncio.Lock()
        
        self.logger.info(
            f"Circuit breaker initialized: {circuit_id} "
            f"(backend={backend.value}, "
            f"failure_threshold={config.failure_threshold}, "
            f"recovery_timeout={config.recovery_timeout_seconds}s)"
        )
    
    async def execute(self, 
                      func: Callable[..., T], 
                      *args,
                      fallback: Optional[Callable[..., Any]] = None,
                      **kwargs) -> Any:
        """执行受保护的函数"""
        async with self._lock:
            state = self._get_effective_state()
            
            if state == CircuitBreakerState.OPEN:
                self.logger.warning(
                    f"Circuit is OPEN: {self.circuit_id}. "
                    f"Rejecting request. "
                    f"Will attempt recovery in {self._get_remaining_recovery_time():.1f}s"
                )
                
                used_fallback = fallback or self.fallback_handler
                if used_fallback:
                    return await self._call_fallback(used_fallback, *args, **kwargs)
                
                raise CircuitOpenError(
                    f"Circuit breaker '{self.circuit_id}' is OPEN. "
                    f"Last failure: {self._format_time(self._metrics.last_failure_time)}"
                )
            
            if state == CircuitBreakerState.HALF_OPEN:
                self.logger.info(
                    f"Circuit is HALF_OPEN: {self.circuit_id}. "
                    f"Testing with limited traffic."
                )
        
        try:
            self._metrics.total_requests += 1
            
            result = await asyncio.wait_for(
                self._call_function(func, *args, **kwargs),
                timeout=self.config.timeout_seconds
            )
            
            await self._on_success()
            
            return result
            
        except asyncio.TimeoutError as e:
            await self._on_timeout(str(e))
            
            used_fallback = fallback or self.fallback_handler
            if used_fallback:
                return await self._call_fallback(used_fallback, *args, **kwargs)
            
            raise CircuitBreakerError(
                f"Circuit breaker '{self.circuit_id}' timeout after {self.config.timeout_seconds}s"
            ) from e
            
        except Exception as e:
            should_ignore = self._should_ignore_exception(e)
            
            if should_ignore:
                self.logger.debug(f"Ignoring exception (in whitelist): {type(e).__name__}")
                raise
            
            await self._on_failure(str(e))
            
            used_fallback = fallback or self.fallback_handler
            if used_fallback:
                return await self._call_fallback(used_fallback, *args, **kwargs)
            
            raise
    
    async def _call_function(self, func: Callable, *args, **kwargs) -> Any:
        """调用函数"""
        if asyncio.iscoroutinefunction(func):
            return await func(*args, **kwargs)
        else:
            return await asyncio.to_thread(func, *args, **kwargs)
    
    async def _call_fallback(self, fallback: Callable, *args, **kwargs) -> Any:
        """调用降级处理"""
        self.logger.info(
            f"Using fallback handler for circuit: {self.circuit_id}"
        )
        
        try:
            if asyncio.iscoroutinefunction(fallback):
                result = await fallback(*args, **kwargs)
            else:
                result = await asyncio.to_thread(fallback, *args, **kwargs)
            
            return FallbackResult(
                success=True,
                result=result,
                fallback_used=True,
                fallback_source=self.circuit_id
            )
            
        except Exception as e:
            self.logger.error(f"Fallback handler also failed: {e}")
            return FallbackResult(
                success=False,
                error_message=str(e),
                fallback_used=True,
                fallback_source=self.circuit_id
            )
    
    async def _on_success(self):
        """处理成功"""
        async with self._lock:
            self._metrics.success_count += 1
            self._metrics.last_success_time = time.time()
            self._metrics.consecutive_failures = 0
            
            if self._state == CircuitBreakerState.HALF_OPEN:
                self._metrics.half_open_success_count += 1
                
                if self._metrics.half_open_success_count >= self.config.success_threshold_in_half_open:
                    self._transition_to_closed()
                    self.logger.info(
                        f"Circuit '{self.circuit_id}' transitioned to CLOSED "
                        f"after {self._metrics.half_open_success_count} successful attempts"
                    )
            else:
                self.logger.debug(f"Circuit '{self.circuit_id}': request succeeded")
    
    async def _on_failure(self, error_message: str):
        """处理失败"""
        async with self._lock:
            self._metrics.failure_count += 1
            self._metrics.last_failure_time = time.time()
            self._metrics.consecutive_failures += 1
            
            if self._metrics.consecutive_failures > self._metrics.max_consecutive_failures:
                self._metrics.max_consecutive_failures = self._metrics.consecutive_failures
            
            self.logger.warning(
                f"Circuit '{self.circuit_id}': request failed. "
                f"Consecutive failures: {self._metrics.consecutive_failures}/{self.config.failure_threshold}. "
                f"Error: {error_message}"
            )
            
            if self._state == CircuitBreakerState.HALF_OPEN:
                self._metrics.half_open_failure_count += 1
                self._transition_to_open("Failed during HALF_OPEN test")
                return
            
            if self._metrics.consecutive_failures >= self.config.failure_threshold:
                self._transition_to_open(
                    f"Consecutive failures threshold reached: {self._metrics.consecutive_failures}"
                )
    
    async def _on_timeout(self, error_message: str):
        """处理超时"""
        async with self._lock:
            self._metrics.timeout_count += 1
            self._metrics.last_failure_time = time.time()
            self._metrics.consecutive_failures += 1
            
            self.logger.warning(
                f"Circuit '{self.circuit_id}': request timed out. "
                f"Timeout: {self.config.timeout_seconds}s"
            )
            
            if self._metrics.consecutive_failures >= self.config.failure_threshold:
                self._transition_to_open(f"Timeout threshold reached")
    
    def _transition_to_open(self, reason: str):
        """转换到打开状态"""
        if self._state == CircuitBreakerState.OPEN:
            return
        
        previous_state = self._state
        self._state = CircuitBreakerState.OPEN
        self._open_time = time.time()
        self._metrics.current_state = "open"
        self._metrics.state_transitions += 1
        
        self._metrics.half_open_success_count = 0
        self._metrics.half_open_failure_count = 0
        
        self.logger.critical(
            f"Circuit '{self.circuit_id}' transitioned from {previous_state.value} to OPEN. "
            f"Reason: {reason}. "
            f"Will remain open for {self.config.recovery_timeout_seconds}s."
        )
    
    def _transition_to_closed(self):
        """转换到关闭状态"""
        previous_state = self._state
        self._state = CircuitBreakerState.CLOSED
        self._open_time = None
        self._metrics.current_state = "closed"
        self._metrics.state_transitions += 1
        self._metrics.consecutive_failures = 0
        
        self.logger.info(
            f"Circuit '{self.circuit_id}' transitioned from {previous_state.value} to CLOSED. "
            f"Service recovered."
        )
    
    def _get_effective_state(self) -> CircuitBreakerState:
        """获取有效状态（考虑恢复超时）"""
        if self._state == CircuitBreakerState.OPEN:
            remaining_time = self._get_remaining_recovery_time()
            
            if remaining_time <= 0:
                self._state = CircuitBreakerState.HALF_OPEN
                self._metrics.current_state = "half_open"
                self._metrics.half_open_attempts = 0
                self._metrics.half_open_success_count = 0
                
                self.logger.info(
                    f"Circuit '{self.circuit_id}' transitioned to HALF_OPEN. "
                    f"Testing service health..."
                )
        
        return self._state
    
    def _get_remaining_recovery_time(self) -> float:
        """获取剩余恢复时间"""
        if self._open_time is None:
            return 0.0
        
        elapsed = time.time() - self._open_time
        return max(0.0, self.config.recovery_timeout_seconds - elapsed)
    
    def _should_ignore_exception(self, exception: Exception) -> bool:
        """检查是否应该忽略异常"""
        exception_type = type(exception).__name__
        
        for ignore_pattern in self.config.ignore_exceptions:
            if ignore_pattern in exception_type:
                return True
        
        return False
    
    def _format_time(self, timestamp: Optional[float]) -> str:
        """格式化时间"""
        if timestamp is None:
            return "never"
        return datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")
    
    def get_state(self) -> CircuitBreakerState:
        """获取当前状态"""
        return self._get_effective_state()
    
    def get_metrics(self) -> CircuitBreakerMetrics:
        """获取指标"""
        self._metrics.current_state = self._get_effective_state().value
        return self._metrics
    
    def force_open(self, reason: str = "Manual override"):
        """强制打开熔断器"""
        asyncio.create_task(self._async_force_open(reason))
    
    async def _async_force_open(self, reason: str):
        """异步强制打开"""
        async with self._lock:
            self._transition_to_open(reason)
    
    def force_close(self):
        """强制关闭熔断器"""
        asyncio.create_task(self._async_force_close())
    
    async def _async_force_close(self):
        """异步强制关闭"""
        async with self._lock:
            self._transition_to_closed()
    
    def reset(self):
        """重置熔断器"""
        asyncio.create_task(self._async_reset())
    
    async def _async_reset(self):
        """异步重置"""
        async with self._lock:
            self._state = CircuitBreakerState.CLOSED
            self._open_time = None
            self._metrics = CircuitBreakerMetrics(
                circuit_id=self.circuit_id,
                backend=self.backend.value,
                current_state="closed"
            )
            self.logger.info(f"Circuit '{self.circuit_id}' has been reset")


class CircuitBreakerRegistry:
    """熔断器注册表"""
    
    _INSTANCE: Optional['CircuitBreakerRegistry'] = None
    
    def __init__(self, default_config: Optional[CircuitBreakerConfig] = None):
        self.default_config = default_config or CircuitBreakerConfig()
        self._circuit_breakers: Dict[str, AsyncCircuitBreaker] = {}
        self._backend_to_circuit: Dict[ExecutionBackend, str] = {}
        self.logger = get_logger("CircuitBreakerRegistry")
    
    @classmethod
    def instance(cls) -> 'CircuitBreakerRegistry':
        """获取单例实例"""
        if cls._INSTANCE is None:
            cls._INSTANCE = CircuitBreakerRegistry()
        return cls._INSTANCE
    
    def get_or_create(self,
                      backend: ExecutionBackend,
                      config: Optional[CircuitBreakerConfig] = None,
                      fallback_handler: Optional[Callable] = None) -> AsyncCircuitBreaker:
        """获取或创建熔断器"""
        circuit_id = f"circuit_{backend.value}"
        
        if circuit_id in self._circuit_breakers:
            return self._circuit_breakers[circuit_id]
        
        effective_config = config or self.default_config
        
        circuit_breaker = AsyncCircuitBreaker(
            circuit_id=circuit_id,
            backend=backend,
            config=effective_config,
            fallback_handler=fallback_handler
        )
        
        self._circuit_breakers[circuit_id] = circuit_breaker
        self._backend_to_circuit[backend] = circuit_id
        
        self.logger.info(f"Created circuit breaker for backend: {backend.value}")
        
        return circuit_breaker
    
    def get(self, backend: ExecutionBackend) -> Optional[AsyncCircuitBreaker]:
        """获取熔断器"""
        circuit_id = f"circuit_{backend.value}"
        return self._circuit_breakers.get(circuit_id)
    
    def get_all_metrics(self) -> Dict[str, CircuitBreakerMetrics]:
        """获取所有熔断器指标"""
        return {
            cb_id: cb.get_metrics()
            for cb_id, cb in self._circuit_breakers.items()
        }
    
    def get_overall_health(self) -> Dict[str, Any]:
        """获取整体健康状态"""
        total_requests = 0
        total_successes = 0
        total_failures = 0
        
        open_circuits = []
        half_open_circuits = []
        closed_circuits = []
        
        for circuit_id, cb in self._circuit_breakers.items():
            state = cb.get_state()
            metrics = cb.get_metrics()
            
            total_requests += metrics.total_requests
            total_successes += metrics.success_count
            total_failures += metrics.failure_count
            
            if state == CircuitBreakerState.OPEN:
                open_circuits.append(circuit_id)
            elif state == CircuitBreakerState.HALF_OPEN:
                half_open_circuits.append(circuit_id)
            else:
                closed_circuits.append(circuit_id)
        
        error_rate = total_failures / total_requests if total_requests > 0 else 0.0
        
        return {
            'total_circuits': len(self._circuit_breakers),
            'open_circuits': open_circuits,
            'half_open_circuits': half_open_circuits,
            'closed_circuits': closed_circuits,
            'total_requests': total_requests,
            'total_successes': total_successes,
            'total_failures': total_failures,
            'error_rate': error_rate,
            'is_healthy': len(open_circuits) == 0 and error_rate < 0.1
        }
    
    def reset_all(self):
        """重置所有熔断器"""
        for cb in self._circuit_breakers.values():
            cb.reset()
        
        self.logger.info("All circuit breakers have been reset")


_circuit_registry: Optional[CircuitBreakerRegistry] = None


def get_circuit_breaker_registry() -> CircuitBreakerRegistry:
    """获取熔断器注册表"""
    global _circuit_registry
    if _circuit_registry is None:
        from utils.config import load_config
        config = load_config()
        _circuit_registry = CircuitBreakerRegistry(config.offloading.circuit_breaker)
    return _circuit_registry
