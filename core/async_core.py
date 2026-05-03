"""
异步IO核心模块
"""
import asyncio
import inspect
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set
from uuid import uuid4

from utils.logger import get_logger


@dataclass
class TaskMetrics:
    """任务指标"""
    task_id: str
    created_time: float = field(default_factory=time.time)
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    execution_time_ms: float = 0.0
    memory_usage_bytes: int = 0
    cpu_usage_percent: float = 0.0
    success: bool = False
    error_message: Optional[str] = None


@dataclass
class ServiceInfo:
    """服务信息"""
    service_id: str
    name: str
    handler: Callable
    is_async: bool
    max_concurrent: int = 100
    current_concurrent: int = 0
    total_requests: int = 0
    error_count: int = 0


class AsyncServiceOrchestrator:
    """异步服务编排器"""
    
    def __init__(self):
        self.logger = get_logger("AsyncServiceOrchestrator")
        self.services: Dict[str, ServiceInfo] = {}
        self.task_metrics: Dict[str, TaskMetrics] = {}
        self.running_tasks: Dict[str, asyncio.Task] = {}
        self.task_queues: Dict[str, asyncio.Queue] = {}
        self.semaphore_map: Dict[str, asyncio.Semaphore] = {}
        self.shutdown_event = asyncio.Event()
        self._lock = asyncio.Lock()
    
    def register_service(self, name: str, handler: Callable, max_concurrent: int = 100) -> str:
        """注册服务"""
        service_id = str(uuid4())
        is_async = inspect.iscoroutinefunction(handler)
        
        service_info = ServiceInfo(
            service_id=service_id,
            name=name,
            handler=handler,
            is_async=is_async,
            max_concurrent=max_concurrent
        )
        
        self.services[service_id] = service_info
        self.task_queues[service_id] = asyncio.Queue()
        self.semaphore_map[service_id] = asyncio.Semaphore(max_concurrent)
        
        self.logger.info(f"Service registered: {name} (ID: {service_id})", 
                        max_concurrent=max_concurrent, is_async=is_async)
        
        return service_id
    
    async def submit_task(self, service_id: str, *args, **kwargs) -> Any:
        """提交任务到服务"""
        if service_id not in self.services:
            raise ValueError(f"Service not found: {service_id}")
        
        task_id = str(uuid4())
        metrics = TaskMetrics(task_id=task_id)
        self.task_metrics[task_id] = metrics
        
        service_info = self.services[service_id]
        
        async with self.semaphore_map[service_id]:
            async with self._lock:
                service_info.current_concurrent += 1
                service_info.total_requests += 1
            
            try:
                metrics.start_time = time.time()
                
                if service_info.is_async:
                    result = await service_info.handler(*args, **kwargs)
                else:
                    result = await asyncio.to_thread(service_info.handler, *args, **kwargs)
                
                metrics.success = True
                return result
                
            except Exception as e:
                metrics.error_message = str(e)
                async with self._lock:
                    service_info.error_count += 1
                self.logger.error(f"Task failed: {task_id}", 
                                service_id=service_id, error=str(e))
                raise
                
            finally:
                metrics.end_time = time.time()
                metrics.execution_time_ms = (metrics.end_time - metrics.start_time) * 1000
                
                async with self._lock:
                    service_info.current_concurrent -= 1
    
    async def submit_task_with_timeout(self, service_id: str, timeout: float, *args, **kwargs) -> Any:
        """带超时的任务提交"""
        return await asyncio.wait_for(self.submit_task(service_id, *args, **kwargs), timeout)
    
    def get_service_info(self, service_id: str) -> Optional[ServiceInfo]:
        """获取服务信息"""
        return self.services.get(service_id)
    
    def get_all_services(self) -> List[ServiceInfo]:
        """获取所有服务"""
        return list(self.services.values())
    
    def get_task_metrics(self, task_id: str) -> Optional[TaskMetrics]:
        """获取任务指标"""
        return self.task_metrics.get(task_id)
    
    def get_system_metrics(self) -> Dict[str, Any]:
        """获取系统指标"""
        total_requests = sum(s.total_requests for s in self.services.values())
        total_errors = sum(s.error_count for s in self.services.values())
        current_concurrent = sum(s.current_concurrent for s in self.services.values())
        
        return {
            'total_services': len(self.services),
            'total_requests': total_requests,
            'total_errors': total_errors,
            'current_concurrent': current_concurrent,
            'error_rate': total_errors / total_requests if total_requests > 0 else 0.0
        }
    
    async def graceful_shutdown(self, timeout: float = 10.0):
        """优雅关闭"""
        self.logger.info("Initiating graceful shutdown")
        self.shutdown_event.set()
        
        for task_id, task in list(self.running_tasks.items()):
            if not task.done():
                task.cancel()
        
        try:
            await asyncio.wait_for(
                asyncio.gather(*self.running_tasks.values(), return_exceptions=True),
                timeout=timeout
            )
        except asyncio.TimeoutError:
            self.logger.warning(f"Shutdown timed out after {timeout} seconds")
        
        self.logger.info("Shutdown complete")


_orchestrator: Optional[AsyncServiceOrchestrator] = None


def get_orchestrator() -> AsyncServiceOrchestrator:
    """获取全局编排器实例"""
    global _orchestrator
    if _orchestrator is None:
        _orchestrator = AsyncServiceOrchestrator()
    return _orchestrator
