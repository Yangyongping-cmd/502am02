"""
轻量级容器模拟模块 - 数字孪生核心
"""
import asyncio
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set
from uuid import uuid4

from utils.config import load_config
from utils.logger import get_logger


class ContainerState(Enum):
    """容器状态枚举"""
    CREATED = "created"
    RUNNING = "running"
    WAITING = "waiting"
    BLOCKED = "blocked"
    TERMINATED = "terminated"
    ERROR = "error"


@dataclass
class ResourceLock:
    """资源锁"""
    lock_id: str
    resource_name: str
    holder_container_id: Optional[str] = None
    waiters: List[str] = field(default_factory=list)
    is_held: bool = False


@dataclass
class ContainerMetrics:
    """容器指标"""
    container_id: str
    created_time: float = field(default_factory=time.time)
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    execution_time_ms: float = 0.0
    cpu_usage_percent: float = 0.0
    memory_usage_bytes: int = 0
    network_io_bytes: int = 0
    disk_io_bytes: int = 0
    lock_acquisitions: int = 0
    lock_contentions: int = 0
    deadlock_suspected: bool = False
    state_transitions: int = 0


@dataclass
class SimulatedContainer:
    """模拟容器"""
    container_id: str
    name: str
    handler: Callable
    state: ContainerState = ContainerState.CREATED
    metrics: Optional[ContainerMetrics] = None
    current_lock_held: Optional[str] = None
    pending_locks: List[str] = field(default_factory=list)
    execution_context: Dict[str, Any] = field(default_factory=dict)
    error_message: Optional[str] = None


class ResourceManager:
    """资源管理器"""
    
    def __init__(self):
        self.logger = get_logger("ResourceManager")
        self.locks: Dict[str, ResourceLock] = {}
        self._lock = threading.Lock()
    
    def create_resource_lock(self, resource_name: str) -> str:
        """创建资源锁"""
        lock_id = str(uuid4())
        with self._lock:
            self.locks[lock_id] = ResourceLock(
                lock_id=lock_id,
                resource_name=resource_name
            )
        self.logger.info(f"Resource lock created: {resource_name} (ID: {lock_id})")
        return lock_id
    
    def acquire_lock(self, lock_id: str, container_id: str, timeout: float = 5.0) -> bool:
        """获取锁"""
        if lock_id not in self.locks:
            return False
        
        with self._lock:
            lock = self.locks[lock_id]
            
            if not lock.is_held:
                lock.is_held = True
                lock.holder_container_id = container_id
                self.logger.debug(f"Lock acquired: {lock_id} by container {container_id}")
                return True
            else:
                lock.waiters.append(container_id)
                self.logger.debug(f"Lock contention: {lock_id} - container {container_id} waiting")
                return False
    
    def release_lock(self, lock_id: str, container_id: str) -> bool:
        """释放锁"""
        if lock_id not in self.locks:
            return False
        
        with self._lock:
            lock = self.locks[lock_id]
            
            if lock.holder_container_id != container_id:
                self.logger.warning(f"Container {container_id} tried to release lock {lock_id} it doesn't hold")
                return False
            
            lock.is_held = False
            lock.holder_container_id = None
            
            if lock.waiters:
                next_holder = lock.waiters.pop(0)
                lock.is_held = True
                lock.holder_container_id = next_holder
                self.logger.debug(f"Lock {lock_id} transferred to waiting container {next_holder}")
            
            self.logger.debug(f"Lock released: {lock_id} by container {container_id}")
            return True
    
    def get_lock_info(self, lock_id: str) -> Optional[ResourceLock]:
        """获取锁信息"""
        return self.locks.get(lock_id)
    
    def get_all_locks(self) -> Dict[str, ResourceLock]:
        """获取所有锁"""
        return dict(self.locks)
    
    def detect_potential_deadlocks(self) -> List[List[str]]:
        """检测潜在死锁（基于资源等待图）"""
        from collections import defaultdict
        
        with self._lock:
            wait_graph = defaultdict(list)
            
            for lock_id, lock in self.locks.items():
                if lock.holder_container_id:
                    for waiter in lock.waiters:
                        wait_graph[waiter].append(lock.holder_container_id)
            
            def has_cycle(node: str, visited: Set[str], recursion_stack: Set[str]) -> bool:
                visited.add(node)
                recursion_stack.add(node)
                
                for neighbor in wait_graph[node]:
                    if neighbor not in visited:
                        if has_cycle(neighbor, visited, recursion_stack):
                            return True
                    elif neighbor in recursion_stack:
                        return True
                
                recursion_stack.remove(node)
                return False
            
            deadlock_chains = []
            visited = set()
            
            for container_id in list(wait_graph.keys()):
                if container_id not in visited:
                    recursion_stack = set()
                    if has_cycle(container_id, set(), recursion_stack):
                        chain = list(recursion_stack)
                        deadlock_chains.append(chain)
                        self.logger.warning(f"Potential deadlock detected: {chain}")
            
            return deadlock_chains


class DigitalTwinOrchestrator:
    """数字孪生编排器"""
    
    def __init__(self):
        self.logger = get_logger("DigitalTwinOrchestrator")
        self.config = load_config()
        self.resource_manager = ResourceManager()
        self.containers: Dict[str, SimulatedContainer] = {}
        self.running_tasks: Dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()
        self.simulation_start_time: Optional[float] = None
        self.simulation_end_time: Optional[float] = None
    
    def create_container(self, name: str, handler: Callable) -> str:
        """创建模拟容器"""
        container_id = str(uuid4())
        
        metrics = ContainerMetrics(container_id=container_id)
        container = SimulatedContainer(
            container_id=container_id,
            name=name,
            handler=handler,
            metrics=metrics,
            state=ContainerState.CREATED
        )
        
        self.containers[container_id] = container
        self.logger.info(f"Container created: {name} (ID: {container_id})")
        
        return container_id
    
    async def run_container(self, container_id: str, *args, **kwargs) -> Any:
        """运行容器"""
        if container_id not in self.containers:
            raise ValueError(f"Container not found: {container_id}")
        
        container = self.containers[container_id]
        
        if container.state not in [ContainerState.CREATED, ContainerState.TERMINATED]:
            raise RuntimeError(f"Container {container_id} is in invalid state: {container.state}")
        
        container.state = ContainerState.RUNNING
        container.metrics.start_time = time.time()
        container.metrics.state_transitions += 1
        
        if self.simulation_start_time is None:
            self.simulation_start_time = time.time()
        
        try:
            self.logger.debug(f"Starting container execution: {container_id}")
            
            if asyncio.iscoroutinefunction(container.handler):
                result = await container.handler(self, container_id, *args, **kwargs)
            else:
                result = await asyncio.to_thread(container.handler, self, container_id, *args, **kwargs)
            
            container.state = ContainerState.TERMINATED
            container.metrics.success = True if hasattr(container.metrics, 'success') else None
            
            return result
            
        except Exception as e:
            container.state = ContainerState.ERROR
            container.error_message = str(e)
            self.logger.error(f"Container execution failed: {container_id}", error=str(e))
            raise
            
        finally:
            container.metrics.end_time = time.time()
            container.metrics.execution_time_ms = (
                container.metrics.end_time - container.metrics.start_time
            ) * 1000
            container.metrics.state_transitions += 1
    
    async def acquire_container_lock(self, container_id: str, resource_name: str, 
                                       timeout: float = 5.0) -> bool:
        """容器获取锁"""
        if container_id not in self.containers:
            return False
        
        container = self.containers[container_id]
        container.metrics.lock_acquisitions += 1
        
        lock_id = None
        for lid, lock in self.resource_manager.get_all_locks().items():
            if lock.resource_name == resource_name:
                lock_id = lid
                break
        
        if lock_id is None:
            lock_id = self.resource_manager.create_resource_lock(resource_name)
        
        acquired = self.resource_manager.acquire_lock(lock_id, container_id, timeout)
        
        if not acquired:
            container.state = ContainerState.WAITING
            container.metrics.lock_contentions += 1
            container.metrics.state_transitions += 1
            container.pending_locks.append(lock_id)
        
        return acquired
    
    def release_container_lock(self, container_id: str, resource_name: str) -> bool:
        """容器释放锁"""
        if container_id not in self.containers:
            return False
        
        container = self.containers[container_id]
        
        for lock_id, lock in self.resource_manager.get_all_locks().items():
            if lock.resource_name == resource_name:
                released = self.resource_manager.release_lock(lock_id, container_id)
                
                if released and container.state == ContainerState.WAITING:
                    container.state = ContainerState.RUNNING
                    container.metrics.state_transitions += 1
                
                return released
        
        return False
    
    def get_container_info(self, container_id: str) -> Optional[SimulatedContainer]:
        """获取容器信息"""
        return self.containers.get(container_id)
    
    def get_all_containers(self) -> List[SimulatedContainer]:
        """获取所有容器"""
        return list(self.containers.values())
    
    def detect_deadlocks(self) -> List[List[str]]:
        """检测死锁"""
        deadlock_chains = self.resource_manager.detect_potential_deadlocks()
        
        for chain in deadlock_chains:
            for container_id in chain:
                if container_id in self.containers:
                    self.containers[container_id].metrics.deadlock_suspected = True
        
        return deadlock_chains
    
    def get_simulation_metrics(self) -> Dict[str, Any]:
        """获取模拟指标"""
        total_containers = len(self.containers)
        running_containers = sum(1 for c in self.containers.values() if c.state == ContainerState.RUNNING)
        waiting_containers = sum(1 for c in self.containers.values() if c.state == ContainerState.WAITING)
        blocked_containers = sum(1 for c in self.containers.values() if c.state == ContainerState.BLOCKED)
        terminated_containers = sum(1 for c in self.containers.values() if c.state == ContainerState.TERMINATED)
        error_containers = sum(1 for c in self.containers.values() if c.state == ContainerState.ERROR)
        
        total_lock_acquisitions = sum(c.metrics.lock_acquisitions for c in self.containers.values() if c.metrics)
        total_lock_contentions = sum(c.metrics.lock_contentions for c in self.containers.values() if c.metrics)
        
        deadlock_suspected = sum(1 for c in self.containers.values() if c.metrics and c.metrics.deadlock_suspected)
        
        return {
            'total_containers': total_containers,
            'running_containers': running_containers,
            'waiting_containers': waiting_containers,
            'blocked_containers': blocked_containers,
            'terminated_containers': terminated_containers,
            'error_containers': error_containers,
            'total_lock_acquisitions': total_lock_acquisitions,
            'total_lock_contentions': total_lock_contentions,
            'deadlock_suspected': deadlock_suspected,
            'simulation_duration_seconds': (
                time.time() - self.simulation_start_time
                if self.simulation_start_time else 0.0
            )
        }


_twin_orchestrator: Optional[DigitalTwinOrchestrator] = None


def get_digital_twin_orchestrator() -> DigitalTwinOrchestrator:
    """获取数字孪生编排器实例"""
    global _twin_orchestrator
    if _twin_orchestrator is None:
        _twin_orchestrator = DigitalTwinOrchestrator()
    return _twin_orchestrator
