"""
WebAssembly/Rust任务卸载机制
"""
import asyncio
import importlib
import inspect
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set
from uuid import uuid4

from utils.config import load_config, OffloadingConfig
from utils.logger import get_logger

try:
    import wasmtime
    WASMTIME_AVAILABLE = True
except ImportError:
    WASMTIME_AVAILABLE = False


class ExecutionBackend(Enum):
    """执行后端"""
    PYTHON = "python"
    WASM = "wasm"
    RUST = "rust"
    AUTO = "auto"


class TaskPriority(Enum):
    """任务优先级"""
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class OffloadedTask:
    """卸载的任务"""
    task_id: str = field(default_factory=lambda: str(uuid4()))
    function_name: str = ""
    original_function: Optional[Callable] = None
    wasm_module_path: Optional[str] = None
    rust_extension_name: Optional[str] = None
    
    backend: ExecutionBackend = ExecutionBackend.PYTHON
    priority: TaskPriority = TaskPriority.NORMAL
    
    created_time: float = field(default_factory=time.time)
    submission_time: Optional[float] = None
    execution_start_time: Optional[float] = None
    execution_end_time: Optional[float] = None
    
    execution_time_ms: float = 0.0
    wasm_execution_time_ms: float = 0.0
    python_execution_time_ms: float = 0.0
    
    success: bool = False
    error_message: Optional[str] = None
    
    result: Optional[Any] = None
    input_args: tuple = field(default_factory=tuple)
    input_kwargs: Dict[str, Any] = field(default_factory=dict)


@dataclass
class OffloadingDecision:
    """卸载决策"""
    decision_id: str = field(default_factory=lambda: str(uuid4()))
    function_name: str = ""
    
    recommended_backend: ExecutionBackend = ExecutionBackend.PYTHON
    confidence: float = 0.0
    
    reasons: List[str] = field(default_factory=list)
    
    estimated_execution_time_python_ms: float = 0.0
    estimated_execution_time_wasm_ms: float = 0.0
    estimated_execution_time_rust_ms: float = 0.0
    
    computational_intensity_score: float = 0.0
    memory_intensity_score: float = 0.0


class BaseExecutor(ABC):
    """基础执行器抽象类"""
    
    @abstractmethod
    async def execute(self, task: OffloadedTask) -> Any:
        """执行任务"""
        pass
    
    @abstractmethod
    def is_available(self) -> bool:
        """检查执行器是否可用"""
        pass


class PythonExecutor(BaseExecutor):
    """Python执行器"""
    
    def __init__(self):
        self.logger = get_logger("PythonExecutor")
    
    async def execute(self, task: OffloadedTask) -> Any:
        """在Python中执行任务"""
        if not task.original_function:
            raise ValueError("No original function provided for Python execution")
        
        try:
            start_time = time.time()
            
            if asyncio.iscoroutinefunction(task.original_function):
                result = await task.original_function(*task.input_args, **task.input_kwargs)
            else:
                result = await asyncio.to_thread(
                    task.original_function, *task.input_args, **task.input_kwargs
                )
            
            execution_time = (time.time() - start_time) * 1000
            task.python_execution_time_ms = execution_time
            
            return result
            
        except Exception as e:
            self.logger.error(f"Python execution failed: {e}")
            raise
    
    def is_available(self) -> bool:
        """Python执行器始终可用"""
        return True


class WasmExecutor(BaseExecutor):
    """WebAssembly执行器"""
    
    def __init__(self):
        self.logger = get_logger("WasmExecutor")
        self._modules: Dict[str, Any] = {}
        self._instances: Dict[str, Any] = {}
    
    async def execute(self, task: OffloadedTask) -> Any:
        """在WebAssembly中执行任务"""
        if not WASMTIME_AVAILABLE:
            self.logger.warning("wasmtime not available, falling back to Python")
            python_executor = PythonExecutor()
            return await python_executor.execute(task)
        
        if not task.wasm_module_path:
            raise ValueError("No WebAssembly module path provided")
        
        try:
            start_time = time.time()
            
            instance = self._get_or_create_instance(task.wasm_module_path)
            
            func_name = task.function_name or "run"
            wasm_func = instance.exports(func_name)
            
            args = self._prepare_wasm_args(task.input_args)
            
            result = wasm_func(*args)
            
            execution_time = (time.time() - start_time) * 1000
            task.wasm_execution_time_ms = execution_time
            
            return result
            
        except Exception as e:
            self.logger.error(f"WebAssembly execution failed: {e}")
            raise
    
    def _get_or_create_instance(self, module_path: str) -> Any:
        """获取或创建WASM实例"""
        if module_path in self._instances:
            return self._instances[module_path]
        
        engine = wasmtime.Engine()
        store = wasmtime.Store(engine)
        
        with open(module_path, 'rb') as f:
            module = wasmtime.Module(engine, f.read())
        
        instance = wasmtime.Instance(store, module, [])
        
        self._modules[module_path] = module
        self._instances[module_path] = instance
        
        self.logger.info(f"Loaded WebAssembly module: {module_path}")
        
        return instance
    
    def _prepare_wasm_args(self, args: tuple) -> list:
        """准备WASM参数"""
        prepared = []
        for arg in args:
            if isinstance(arg, int):
                prepared.append(arg)
            elif isinstance(arg, float):
                prepared.append(arg)
            elif isinstance(arg, list) and all(isinstance(x, int) for x in arg):
                prepared.append(arg)
            else:
                self.logger.warning(f"Unsupported argument type for WASM: {type(arg)}")
                prepared.append(arg)
        
        return prepared
    
    def is_available(self) -> bool:
        """检查WASM执行器是否可用"""
        return WASMTIME_AVAILABLE


class RustExecutor(BaseExecutor):
    """Rust扩展执行器"""
    
    def __init__(self):
        self.logger = get_logger("RustExecutor")
        self._extensions: Dict[str, Any] = {}
    
    async def execute(self, task: OffloadedTask) -> Any:
        """在Rust扩展中执行任务"""
        if not task.rust_extension_name:
            raise ValueError("No Rust extension name provided")
        
        try:
            start_time = time.time()
            
            extension = self._get_or_load_extension(task.rust_extension_name)
            
            func_name = task.function_name or "run"
            rust_func = getattr(extension, func_name, None)
            
            if not rust_func:
                raise AttributeError(f"Function {func_name} not found in Rust extension")
            
            if asyncio.iscoroutinefunction(rust_func):
                result = await rust_func(*task.input_args, **task.input_kwargs)
            else:
                result = await asyncio.to_thread(
                    rust_func, *task.input_args, **task.input_kwargs
                )
            
            execution_time = (time.time() - start_time) * 1000
            
            return result
            
        except Exception as e:
            self.logger.error(f"Rust extension execution failed: {e}")
            raise
    
    def _get_or_load_extension(self, extension_name: str) -> Any:
        """获取或加载Rust扩展"""
        if extension_name in self._extensions:
            return self._extensions[extension_name]
        
        try:
            extension = importlib.import_module(extension_name)
            self._extensions[extension_name] = extension
            self.logger.info(f"Loaded Rust extension: {extension_name}")
            return extension
        except ImportError as e:
            self.logger.error(f"Failed to load Rust extension {extension_name}: {e}")
            raise
    
    def is_available(self) -> bool:
        """检查Rust执行器是否可用"""
        return True


class OffloadingDecisionEngine:
    """卸载决策引擎"""
    
    def __init__(self, config: OffloadingConfig):
        self.config = config
        self.logger = get_logger("OffloadingDecisionEngine")
        
        self._execution_history: Dict[str, List[Dict[str, Any]]] = {}
        self._performance_profiles: Dict[str, Dict[ExecutionBackend, float]] = {}
        
        self.python_executor = PythonExecutor()
        self.wasm_executor = WasmExecutor()
        self.rust_executor = RustExecutor()
    
    def make_decision(self, 
                      function_name: str,
                      function: Callable,
                      args: tuple,
                      kwargs: Dict[str, Any],
                      task_priority: TaskPriority = TaskPriority.NORMAL) -> OffloadingDecision:
        """做出卸载决策"""
        decision = OffloadingDecision(function_name=function_name)
        
        if self.config.offloading_policy == "python_only":
            decision.recommended_backend = ExecutionBackend.PYTHON
            decision.reasons.append("Policy: Python only")
            decision.confidence = 1.0
            return decision
        
        if self.config.offloading_policy == "wasm_only":
            if self.wasm_executor.is_available():
                decision.recommended_backend = ExecutionBackend.WASM
                decision.reasons.append("Policy: WASM only")
                decision.confidence = 1.0
                return decision
            else:
                decision.recommended_backend = ExecutionBackend.PYTHON
                decision.reasons.append("WASM not available, falling back to Python")
                return decision
        
        intensity = self._calculate_computational_intensity(function, args, kwargs)
        decision.computational_intensity_score = intensity
        
        estimates = self._estimate_execution_times(function_name, intensity)
        decision.estimated_execution_time_python_ms = estimates.get(ExecutionBackend.PYTHON, 0.0)
        decision.estimated_execution_time_wasm_ms = estimates.get(ExecutionBackend.WASM, 0.0)
        decision.estimated_execution_time_rust_ms = estimates.get(ExecutionBackend.RUST, 0.0)
        
        threshold = self.config.computational_threshold_ms
        
        if intensity > 0.7 and decision.estimated_execution_time_python_ms > threshold:
            if self.wasm_executor.is_available() and decision.estimated_execution_time_wasm_ms < decision.estimated_execution_time_python_ms:
                decision.recommended_backend = ExecutionBackend.WASM
                decision.reasons.append(f"High computational intensity ({intensity:.2f}), WASM estimated faster")
                decision.confidence = 0.8
            elif self.rust_executor.is_available():
                decision.recommended_backend = ExecutionBackend.RUST
                decision.reasons.append(f"High computational intensity ({intensity:.2f}), using Rust extension")
                decision.confidence = 0.7
            else:
                decision.recommended_backend = ExecutionBackend.PYTHON
                decision.reasons.append("High intensity but no accelerated backend available")
                decision.confidence = 0.5
        else:
            decision.recommended_backend = ExecutionBackend.PYTHON
            decision.reasons.append(f"Low/medium computational intensity ({intensity:.2f}), Python is efficient enough")
            decision.confidence = 0.9
        
        if task_priority in [TaskPriority.HIGH, TaskPriority.CRITICAL]:
            decision.recommended_backend = ExecutionBackend.PYTHON
            decision.reasons.append("High/CRITICAL priority, using Python for reliability")
            decision.confidence = 0.95
        
        self.logger.info(
            f"Offloading decision for {function_name}: "
            f"backend={decision.recommended_backend.value}, "
            f"intensity={intensity:.2f}",
            confidence=decision.confidence
        )
        
        return decision
    
    def _calculate_computational_intensity(self, 
                                           function: Callable,
                                           args: tuple,
                                           kwargs: Dict[str, Any]) -> float:
        """计算计算强度"""
        intensity = 0.0
        
        if args:
            for arg in args:
                if isinstance(arg, list) and len(arg) > 1000:
                    intensity += 0.3
                elif isinstance(arg, dict) and len(arg) > 500:
                    intensity += 0.2
                elif hasattr(arg, '__len__') and len(arg) > 100:
                    intensity += 0.1
        
        func_name = function.__name__ if hasattr(function, '__name__') else str(function)
        
        keywords = ['matrix', 'compute', 'calculate', 'transform', 'process', 'encrypt', 'decrypt']
        for keyword in keywords:
            if keyword in func_name.lower():
                intensity += 0.15
        
        try:
            source = inspect.getsource(function)
            loop_count = source.count('for ') + source.count('while ')
            if loop_count > 3:
                intensity += 0.2
            if loop_count > 6:
                intensity += 0.2
            
            recursive_count = source.count(func_name + '(')
            if recursive_count > 1:
                intensity += 0.15
        except (TypeError, OSError):
            pass
        
        return min(intensity, 1.0)
    
    def _estimate_execution_times(self, 
                                   function_name: str,
                                   intensity: float) -> Dict[ExecutionBackend, float]:
        """估计执行时间"""
        estimates = {}
        
        base_time = 10.0 + intensity * 1000.0
        
        estimates[ExecutionBackend.PYTHON] = base_time
        
        if intensity > 0.5:
            wasm_speedup = 2.0 + intensity * 3.0
            estimates[ExecutionBackend.WASM] = base_time / wasm_speedup
        else:
            estimates[ExecutionBackend.WASM] = base_time * 1.2
        
        if intensity > 0.4:
            rust_speedup = 3.0 + intensity * 4.0
            estimates[ExecutionBackend.RUST] = base_time / rust_speedup
        else:
            estimates[ExecutionBackend.RUST] = base_time * 1.1
        
        if function_name in self._performance_profiles:
            profile = self._performance_profiles[function_name]
            for backend, time_ms in profile.items():
                estimates[backend] = time_ms
        
        return estimates
    
    def record_execution(self, task: OffloadedTask):
        """记录执行结果"""
        function_name = task.function_name
        
        if function_name not in self._execution_history:
            self._execution_history[function_name] = []
        
        self._execution_history[function_name].append({
            'backend': task.backend.value,
            'execution_time_ms': task.execution_time_ms,
            'success': task.success,
            'timestamp': time.time()
        })
        
        if task.success:
            if function_name not in self._performance_profiles:
                self._performance_profiles[function_name] = {}
            
            if task.backend not in self._performance_profiles[function_name]:
                self._performance_profiles[function_name][task.backend] = task.execution_time_ms
            else:
                current = self._performance_profiles[function_name][task.backend]
                self._performance_profiles[function_name][task.backend] = (
                    current * 0.8 + task.execution_time_ms * 0.2
                )


class TaskOffloader:
    """任务卸载器"""
    
    def __init__(self):
        self.config = load_config()
        self.offloading_config = self.config.offloading
        self.logger = get_logger("TaskOffloader")
        
        self.decision_engine = OffloadingDecisionEngine(self.offloading_config)
        
        self.python_executor = PythonExecutor()
        self.wasm_executor = WasmExecutor()
        self.rust_executor = RustExecutor()
        
        self._task_queue: asyncio.Queue = asyncio.Queue()
        self._running_tasks: Dict[str, OffloadedTask] = {}
        self._is_processing = False
        self._processing_task: Optional[asyncio.Task] = None
    
    async def offload(self,
                      function: Callable,
                      *args,
                      wasm_module_path: Optional[str] = None,
                      rust_extension_name: Optional[str] = None,
                      priority: TaskPriority = TaskPriority.NORMAL,
                      force_backend: Optional[ExecutionBackend] = None,
                      **kwargs) -> Any:
        """卸载任务执行"""
        function_name = function.__name__ if hasattr(function, '__name__') else str(function)
        
        task = OffloadedTask(
            function_name=function_name,
            original_function=function,
            wasm_module_path=wasm_module_path,
            rust_extension_name=rust_extension_name,
            priority=priority,
            input_args=args,
            input_kwargs=kwargs
        )
        
        if force_backend:
            task.backend = force_backend
            self.logger.info(f"Forcing backend: {force_backend.value} for {function_name}")
        else:
            decision = self.decision_engine.make_decision(
                function_name, function, args, kwargs, priority
            )
            task.backend = decision.recommended_backend
        
        task.submission_time = time.time()
        
        return await self._execute_task(task)
    
    async def _execute_task(self, task: OffloadedTask) -> Any:
        """执行任务"""
        task.execution_start_time = time.time()
        self._running_tasks[task.task_id] = task
        
        try:
            self.logger.info(
                f"Executing task {task.task_id} ({task.function_name}) "
                f"on backend: {task.backend.value}"
            )
            
            if task.backend == ExecutionBackend.PYTHON:
                result = await self.python_executor.execute(task)
            elif task.backend == ExecutionBackend.WASM:
                if self.wasm_executor.is_available():
                    result = await self.wasm_executor.execute(task)
                else:
                    self.logger.warning("WASM executor not available, falling back to Python")
                    result = await self.python_executor.execute(task)
            elif task.backend == ExecutionBackend.RUST:
                result = await self.rust_executor.execute(task)
            else:
                result = await self.python_executor.execute(task)
            
            task.success = True
            task.result = result
            
            return result
            
        except Exception as e:
            task.success = False
            task.error_message = str(e)
            
            if task.backend != ExecutionBackend.PYTHON:
                self.logger.warning(
                    f"{task.backend.value} execution failed, falling back to Python: {e}"
                )
                task.backend = ExecutionBackend.PYTHON
                return await self.python_executor.execute(task)
            else:
                self.logger.error(f"Task execution failed: {e}")
                raise
                
        finally:
            task.execution_end_time = time.time()
            task.execution_time_ms = (
                task.execution_end_time - task.execution_start_time
            ) * 1000
            
            self.decision_engine.record_execution(task)
            
            if task.task_id in self._running_tasks:
                del self._running_tasks[task.task_id]
    
    def create_decorator(self,
                         wasm_module_path: Optional[str] = None,
                         rust_extension_name: Optional[str] = None,
                         priority: TaskPriority = TaskPriority.NORMAL):
        """创建装饰器"""
        def decorator(func: Callable) -> Callable:
            async def wrapper(*args, **kwargs):
                return await self.offload(
                    func,
                    *args,
                    wasm_module_path=wasm_module_path,
                    rust_extension_name=rust_extension_name,
                    priority=priority,
                    **kwargs
                )
            return wrapper
        return decorator
    
    def get_offloading_stats(self) -> Dict[str, Any]:
        """获取卸载统计"""
        total_tasks = len(self.decision_engine._execution_history)
        
        backend_counts = {
            'python': 0,
            'wasm': 0,
            'rust': 0
        }
        
        total_execution_time = {'python': 0.0, 'wasm': 0.0, 'rust': 0.0}
        
        for function_name, history in self.decision_engine._execution_history.items():
            for record in history:
                backend = record['backend']
                if backend in backend_counts:
                    backend_counts[backend] += 1
                    total_execution_time[backend] += record['execution_time_ms']
        
        return {
            'total_tasks': total_tasks,
            'backend_distribution': backend_counts,
            'total_execution_time_ms': total_execution_time,
            'running_tasks': len(self._running_tasks),
            'performance_profiles': {
                k: {bk.value: v for bk, v in p.items()}
                for k, p in self.decision_engine._performance_profiles.items()
            }
        }


_offloader: Optional[TaskOffloader] = None


def get_task_offloader() -> TaskOffloader:
    """获取任务卸载器实例"""
    global _offloader
    if _offloader is None:
        _offloader = TaskOffloader()
    return _offloader
