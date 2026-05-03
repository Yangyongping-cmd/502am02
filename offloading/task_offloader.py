"""
WebAssembly/Rust任务卸载机制 - 类型安全重构版本
"""
import asyncio
import importlib
import inspect
import sys
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from uuid import uuid4

from utils.config import (
    load_config, 
    OffloadingConfig, 
    ExecutionBackend,
    CircuitBreakerState
)
from utils.logger import get_logger
from utils.secure_serialization import (
    SecureSerializer, 
    TypeRegistry, 
    ValidationError,
    get_secure_serializer
)
from utils.circuit_breaker import (
    AsyncCircuitBreaker,
    CircuitBreakerRegistry,
    FallbackResult,
    CircuitOpenError,
    get_circuit_breaker_registry
)

try:
    import wasmtime
    WASMTIME_AVAILABLE = True
except ImportError:
    WASMTIME_AVAILABLE = False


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
    
    serialized_metadata: Optional[bytes] = None
    validation_errors: List[str] = field(default_factory=list)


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
    
    type_validation_required: bool = False
    circuit_breaker_required: bool = False


@dataclass
class RustExtensionInfo:
    """Rust扩展信息"""
    module_name: str
    is_whitelisted: bool = False
    is_loaded: bool = False
    loaded_time: Optional[float] = None
    module: Optional[Any] = None
    exported_functions: List[str] = field(default_factory=list)
    load_error: Optional[str] = None


class RustExtensionLoader:
    """Rust扩展加载器 - 基于白名单的预加载机制"""
    
    def __init__(self, config: OffloadingConfig):
        self.config = config
        self.rust_config = config.rust_extension
        self.logger = get_logger("RustExtensionLoader")
        
        self._extensions: Dict[str, RustExtensionInfo] = {}
        self._whitelist: Set[str] = set(self.rust_config.whitelist_extensions)
        
        self._preload_whitelist()
    
    def _preload_whitelist(self):
        """预加载白名单中的扩展"""
        if not self.rust_config.preload_enabled:
            self.logger.info("Rust extension preloading disabled")
            return
        
        for extension_name in self._whitelist:
            info = RustExtensionInfo(
                module_name=extension_name,
                is_whitelisted=True
            )
            
            try:
                self._load_extension_internal(info)
                self.logger.info(f"Preloaded Rust extension: {extension_name}")
            except Exception as e:
                info.load_error = str(e)
                self.logger.warning(f"Failed to preload Rust extension {extension_name}: {e}")
            
            self._extensions[extension_name] = info
    
    def _load_extension_internal(self, info: RustExtensionInfo):
        """内部加载扩展"""
        if self.rust_config.runtime_dynamic_import_allowed:
            module = importlib.import_module(info.module_name)
        else:
            if info.module_name not in self._whitelist:
                raise SecurityError(
                    f"Rust extension '{info.module_name}' is not in whitelist. "
                    f"Runtime dynamic import is disabled. "
                    f"Whitelist: {self._whitelist}"
                )
            
            module = importlib.import_module(info.module_name)
        
        info.module = module
        info.is_loaded = True
        info.loaded_time = time.time()
        
        exported_funcs = []
        for name in dir(module):
            if not name.startswith('_'):
                attr = getattr(module, name)
                if callable(attr):
                    exported_funcs.append(name)
        
        info.exported_functions = exported_funcs
    
    def load_extension(self, extension_name: str) -> RustExtensionInfo:
        """加载Rust扩展"""
        if extension_name in self._extensions:
            return self._extensions[extension_name]
        
        is_whitelisted = extension_name in self._whitelist
        
        info = RustExtensionInfo(
            module_name=extension_name,
            is_whitelisted=is_whitelisted
        )
        
        if not is_whitelisted and not self.rust_config.runtime_dynamic_import_allowed:
            raise SecurityError(
                f"Security violation: Attempted to load non-whitelisted Rust extension '{extension_name}'. "
                f"Runtime dynamic import is disabled. "
                f"Please add this extension to the whitelist configuration."
            )
        
        try:
            self._load_extension_internal(info)
            self._extensions[extension_name] = info
            self.logger.info(f"Loaded Rust extension: {extension_name}")
        except Exception as e:
            info.load_error = str(e)
            self.logger.error(f"Failed to load Rust extension {extension_name}: {e}")
            raise
        
        return info
    
    def get_extension(self, extension_name: str) -> Optional[RustExtensionInfo]:
        """获取已加载的扩展"""
        return self._extensions.get(extension_name)
    
    def is_whitelisted(self, extension_name: str) -> bool:
        """检查是否在白名单中"""
        return extension_name in self._whitelist
    
    def get_loaded_extensions(self) -> Dict[str, RustExtensionInfo]:
        """获取所有已加载的扩展"""
        return dict(self._extensions)
    
    def add_to_whitelist(self, extension_name: str):
        """添加到白名单"""
        self._whitelist.add(extension_name)
        self.logger.info(f"Added '{extension_name}' added to whitelist")


class SecurityError(Exception):
    """安全错误"""
    pass


class BaseExecutor(ABC):
    """基础执行器抽象类"""
    
    def __init__(self, 
                 config: OffloadingConfig):
        self.config = config
        self.logger = get_logger(self.__class__.__name__)
        self._secure_serializer: Optional[SecureSerializer] = None
    
    @property
    def secure_serializer(self) -> SecureSerializer:
        """获取安全序列化器"""
        if self._secure_serializer is None:
            self._secure_serializer = get_secure_serializer(
                self.config.security.serialization_protocol
            )
        return self._secure_serializer
    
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
    
    def __init__(self, config: OffloadingConfig):
        super().__init__(config)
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


class SecureWasmExecutor(BaseExecutor):
    """安全的WebAssembly执行器"""
    
    def __init__(self, config: OffloadingConfig):
        super().__init__(config)
        self.logger = get_logger("SecureWasmExecutor")
        self._modules: Dict[str, Any] = {}
        self._instances: Dict[str, Any] = {}
        self._type_registry = TypeRegistry.instance()
    
    async def execute(self, task: OffloadedTask) -> Any:
        """在WebAssembly中执行任务 - 类型安全"""
        if not WASMTIME_AVAILABLE:
            raise RuntimeError("WASM runtime not available")
        
        if not task.wasm_module_path:
            raise ValueError("No WebAssembly module path provided")
        
        try:
            self.logger.debug(f"Validating arguments for WASM execution...")
            prepared_args, metadata_bytes = self.secure_serializer.prepare_wasm_args(
                task.input_args,
                expected_types=None
            )
            task.serialized_metadata = metadata_bytes
            
            self.logger.debug(
                f"Arguments validated for WASM: "
                f"types={[self._get_arg_types(prepared_args)}"
            )
            
            start_time = time.time()
            
            instance = self._get_or_create_instance(task.wasm_module_path)
            
            func_name = task.function_name or "run"
            
            try:
                wasm_func = instance.exports(func_name)
            except Exception as e:
                raise ValueError(
                    f"Function '{func_name}' not found in WASM module. "
                    f"Available exports: {self._get_exports(instance)}"
                )
            
            self.logger.debug(
                f"Calling WASM function '{func_name}' with {len(prepared_args)} arguments"
            )
            
            result = wasm_func(*prepared_args)
            
            execution_time = (time.time() - start_time) * 1000
            task.wasm_execution_time_ms = execution_time
            
            self.logger.debug(
                f"WASM execution completed: {task.wasm_execution_time_ms:.2f}ms"
            )
            
            return result
            
        except ValidationError as e:
            task.validation_errors.append(str(e))
            self.logger.error(f"WASM argument validation failed: {e}")
            raise
        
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
        
        self.logger.info(
            f"Loaded WebAssembly module: {module_path}, "
            f"exports: {self._get_exports(instance)}"
        )
        
        return instance
    
    def _get_exports(self, instance: Any) -> List[str]:
        """获取导出函数列表"""
        exports = []
        for export in instance.exports:
            exports.append(export.name)
        return exports
    
    def _get_arg_types(self, args: List[Any]) -> List[str]:
        """获取参数类型"""
        types = []
        for arg in args:
            if isinstance(arg, bool):
                types.append('bool')
            elif isinstance(arg, int):
                types.append('int')
            elif isinstance(arg, float):
                types.append('float')
            elif isinstance(arg, bytes):
                types.append(f'bytes[{len(arg)}]')
            elif isinstance(arg, str):
                types.append(f'str[{len(arg)}]')
            elif isinstance(arg, list):
                arg_types = self._get_arg_types(arg[:1]) if arg else ['?']
                types.append(f'list[{arg_types[0]}]')
            else:
                types.append(type(arg).__name__)
        return types
    
    def is_available(self) -> bool:
        """检查WASM执行器是否可用"""
        return WASMTIME_AVAILABLE


class SecureRustExecutor(BaseExecutor):
    """安全的Rust扩展执行器"""
    
    def __init__(self, 
                 config: OffloadingConfig,
                 extension_loader: RustExtensionLoader):
        super().__init__(config)
        self.logger = get_logger("SecureRustExecutor")
        self._extension_loader = extension_loader
    
    async def execute(self, task: OffloadedTask) -> Any:
        """在Rust扩展中执行任务 - 白名单验证"""
        if not task.rust_extension_name:
            raise ValueError("No Rust extension name provided")
        
        if not self._extension_loader.is_whitelisted(task.rust_extension_name):
            raise SecurityError(
                f"Security violation: Rust extension '{task.rust_extension_name}' "
                f"is not in whitelist and runtime dynamic import is disabled. "
                f"Please configure it to the whitelist first."
            )
        
        try:
            self.logger.debug(
                f"Loading Rust extension: {task.rust_extension_name}"
            )
            
            extension_info = self._extension_loader.load_extension(
                task.rust_extension_name
            )
            
            if not extension_info.is_loaded:
                raise RuntimeError(
                    f"Rust extension '{task.rust_extension_name}' failed to load: "
                    f"{extension_info.load_error}"
                )
            
            func_name = task.function_name or "run"
            
            if func_name not in extension_info.exported_functions:
                raise AttributeError(
                    f"Function '{func_name}' not found in Rust extension "
                    f"'{task.rust_extension_name}'. "
                    f"Available functions: {extension_info.exported_functions}"
                )
            
            start_time = time.time()
            
            rust_func = getattr(extension_info.module, func_name)
            
            self.logger.debug(
                f"Calling Rust function '{func_name}' in extension "
                f"'{task.rust_extension_name}'"
            )
            
            if asyncio.iscoroutinefunction(rust_func):
                result = await rust_func(*task.input_args, **task.input_kwargs)
            else:
                result = await asyncio.to_thread(
                    rust_func, *task.input_args, **task.input_kwargs
                )
            
            execution_time = (time.time() - start_time) * 1000
            
            self.logger.debug(
                f"Rust execution completed: {execution_time:.2f}ms"
            )
            
            return result
            
        except SecurityError:
            raise
        
        except Exception as e:
            self.logger.error(
                f"Rust extension '{task.rust_extension_name}' execution failed: {e}"
            )
            raise
    
    def is_available(self) -> bool:
        """检查Rust执行器是否可用"""
        return True


class OffloadingDecisionEngine:
    """卸载决策引擎"""
    
    def __init__(self, config: OffloadingConfig):
        self.config = config
        self.security_config = config.security
        self.circuit_config = config.circuit_breaker
        self.logger = get_logger("OffloadingDecisionEngine")
        
        self._execution_history: Dict[str, List[Dict[str, Any]]] = {}
        self._performance_profiles: Dict[str, Dict[ExecutionBackend, float]] = {}
        
        self._type_registry = TypeRegistry.instance()
    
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
            decision.recommended_backend = ExecutionBackend.WASM
            decision.reasons.append("Policy: WASM only")
            decision.confidence = 1.0
            decision.type_validation_required = True
            decision.circuit_breaker_required = True
            return decision
        
        intensity = self._calculate_computational_intensity(function, args, kwargs)
        decision.computational_intensity_score = intensity
        
        estimates = self._estimate_execution_times(function_name, intensity)
        decision.estimated_execution_time_python_ms = estimates.get(ExecutionBackend.PYTHON, 0.0)
        decision.estimated_execution_time_wasm_ms = estimates.get(ExecutionBackend.WASM, 0.0)
        decision.estimated_execution_time_rust_ms = estimates.get(ExecutionBackend.RUST, 0.0)
        
        threshold = self.config.computational_threshold_ms
        
        if intensity > 0.7 and decision.estimated_execution_time_python_ms > threshold:
            if self.config.enable_wasm_offloading and decision.estimated_execution_time_wasm_ms < decision.estimated_execution_time_python_ms:
                decision.recommended_backend = ExecutionBackend.WASM
                decision.reasons.append(f"High computational intensity ({intensity:.2f}), WASM estimated faster")
                decision.confidence = 0.8
                decision.type_validation_required = True
                decision.circuit_breaker_required = True
            elif self.config.enable_rust_offloading:
                    decision.recommended_backend = ExecutionBackend.RUST
                    decision.reasons.append(f"High computational intensity ({intensity:.2f}), using Rust extension")
                    decision.confidence = 0.7
                    decision.circuit_breaker_required = True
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
            f"intensity={intensity:.2f}, "
            f"type_validation={decision.type_validation_required}, "
            f"circuit_breaker={decision.circuit_breaker_required}"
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


class SecureTaskOffloader:
    """安全的任务卸载器"""
    
    def __init__(self):
        self.config = load_config()
        self.offloading_config = self.config.offloading
        self.logger = get_logger("SecureTaskOffloader")
        
        self.decision_engine = OffloadingDecisionEngine(self.offloading_config)
        
        self.python_executor = PythonExecutor(self.offloading_config)
        self.wasm_executor = SecureWasmExecutor(self.offloading_config)
        self.rust_extension_loader = RustExtensionLoader(self.offloading_config)
        self.rust_executor = SecureRustExecutor(
            self.offloading_config, 
            self.rust_extension_loader
        )
        
        self._circuit_registry = get_circuit_breaker_registry()
        
        self._setup_circuit_breakers()
        
        self._task_queue: asyncio.Queue = asyncio.Queue()
        self._running_tasks: Dict[str, OffloadedTask] = {}
        self._is_processing = False
        self._processing_task: Optional[asyncio.Task] = None
    
    def _setup_circuit_breakers(self):
        """设置熔断器"""
        for backend in [ExecutionBackend.WASM, ExecutionBackend.RUST]:
            self._circuit_registry.get_or_create(
                backend,
                config=self.offloading_config.circuit_breaker
            )
        
        self.logger.info("Circuit breakers initialized for WASM and Rust backends")
    
    def _get_circuit_breaker(self, backend: ExecutionBackend) -> Optional[AsyncCircuitBreaker]:
        """获取熔断器"""
        if backend in [ExecutionBackend.WASM, ExecutionBackend.RUST]:
            return self._circuit_registry.get(backend)
        return None
    
    async def offload(self,
                      function: Callable,
                      *args,
                      wasm_module_path: Optional[str] = None,
                      rust_extension_name: Optional[str] = None,
                      priority: TaskPriority = TaskPriority.NORMAL,
                      force_backend: Optional[ExecutionBackend] = None,
                      fallback: Optional[Callable] = None,
                      **kwargs) -> Any:
        """卸载任务执行 - 安全版本"""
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
        
        return await self._execute_task_with_circuit_breaker(task, fallback)
    
    async def _execute_task_with_circuit_breaker(self, 
                                                   task: OffloadedTask,
                                                   fallback: Optional[Callable] = None) -> Any:
        """带熔断器的任务执行"""
        task.execution_start_time = time.time()
        self._running_tasks[task.task_id] = task
        
        try:
            self.logger.info(
                f"Executing task {task.task_id} ({task.function_name}) "
                f"on backend: {task.backend.value}"
            )
            
            if task.backend == ExecutionBackend.PYTHON:
                return await self._execute_python(task)
            
            elif task.backend == ExecutionBackend.WASM:
                return await self._execute_wasm_with_circuit_breaker(task, fallback)
            
            elif task.backend == ExecutionBackend.RUST:
                return await self._execute_rust_with_circuit_breaker(task, fallback)
            
            else:
                return await self._execute_python(task)
                
        finally:
            task.execution_end_time = time.time()
            task.execution_time_ms = (
                task.execution_end_time - task.execution_start_time
            ) * 1000
            
            self.decision_engine.record_execution(task)
            
            if task.task_id in self._running_tasks:
                del self._running_tasks[task.task_id]
    
    async def _execute_python(self, task: OffloadedTask) -> Any:
        """执行Python任务"""
        result = await self.python_executor.execute(task)
        task.success = True
        task.result = result
        return result
    
    async def _execute_wasm_with_circuit_breaker(self, 
                                                   task: OffloadedTask,
                                                   fallback: Optional[Callable] = None) -> Any:
        """带熔断器的WASM执行"""
        circuit_breaker = self._get_circuit_breaker(ExecutionBackend.WASM)
        
        if circuit_breaker is None:
            return await self._execute_wasm_direct(task, fallback)
        
        async def wasm_execution_wrapper():
            return await self._execute_wasm_direct(task, fallback)
        
        try:
            result = await circuit_breaker.execute(
                wasm_execution_wrapper,
                fallback=fallback
            )
            
            if isinstance(result, FallbackResult):
                if result.success:
                    self.logger.info(
                    f"WASM circuit fallback used for {task.function_name}, "
                    f"fallback result returned"
                )
                    return result.result
                else:
                    raise RuntimeError(
                        f"WASM execution failed and fallback also failed: "
                        f"{result.error_message}"
                    )
            
            return result
            
        except CircuitOpenError:
            self.logger.warning(
                f"WASM circuit is OPEN for {task.function_name}, "
                f"falling back to Python"
            )
            return await self._execute_python(task)
    
    async def _execute_wasm_direct(self, 
                                      task: OffloadedTask,
                                      fallback: Optional[Callable] = None) -> Any:
        """直接执行WASM"""
        if not self.wasm_executor.is_available():
            self.logger.warning(
                "WASM executor not available, falling back to Python"
            )
            return await self._execute_python(task)
        
        try:
            result = await self.wasm_executor.execute(task)
            task.success = True
            task.result = result
            return result
            
        except (ValidationError, SecurityError) as e:
            self.logger.error(
                f"WASM security/validation error: {e}, "
                f"NOT falling back to Python for security reasons"
            )
            task.success = False
            task.error_message = str(e)
            raise
            
        except Exception as e:
            self.logger.warning(
                f"WASM execution failed: {e}"
            )
            raise
    
    async def _execute_rust_with_circuit_breaker(self, 
                                                   task: OffloadedTask,
                                                   fallback: Optional[Callable] = None) -> Any:
        """带熔断器的Rust执行"""
        circuit_breaker = self._get_circuit_breaker(ExecutionBackend.RUST)
        
        if circuit_breaker is None:
            return await self._execute_rust_direct(task, fallback)
        
        async def rust_execution_wrapper():
            return await self._execute_rust_direct(task, fallback)
        
        try:
            result = await circuit_breaker.execute(
                rust_execution_wrapper,
                fallback=fallback
            )
            
            if isinstance(result, FallbackResult):
                if result.success:
                    self.logger.info(
                    f"Rust circuit fallback used for {task.function_name}, "
                    f"fallback result returned"
                )
                    return result.result
                else:
                    raise RuntimeError(
                        f"Rust execution failed and fallback also failed: "
                        f"{result.error_message}"
                    )
            
            return result
            
        except CircuitOpenError:
            self.logger.warning(
                f"Rust circuit is OPEN for {task.function_name}, "
                f"falling back to Python"
            )
            return await self._execute_python(task)
    
    async def _execute_rust_direct(self, 
                                      task: OffloadedTask,
                                      fallback: Optional[Callable] = None) -> Any:
        """直接执行Rust"""
        try:
            result = await self.rust_executor.execute(task)
            task.success = True
            task.result = result
            return result
            
        except SecurityError as e:
            self.logger.error(
                f"Rust security error: {e}, "
                f"NOT falling back to Python for security reasons"
            )
            task.success = False
            task.error_message = str(e)
            raise
            
        except Exception as e:
            self.logger.warning(
                f"Rust execution failed: {e}"
            )
            raise
    
    def register_rust_extension(self, extension_name: str):
        """注册Rust扩展到白名单"""
        self.rust_extension_loader.add_to_whitelist(extension_name)
    
    def get_circuit_breaker_status(self, backend: ExecutionBackend) -> Optional[Dict[str, Any]]:
        """获取熔断器状态"""
        circuit_breaker = self._get_circuit_breaker(backend)
        if circuit_breaker:
            metrics = circuit_breaker.get_metrics()
            return {
                'state': circuit_breaker.get_state().value,
                'metrics': {
                    'total_requests': metrics.total_requests,
                    'success_count': metrics.success_count,
                    'failure_count': metrics.failure_count,
                    'timeout_count': metrics.timeout_count,
                    'consecutive_failures': metrics.consecutive_failures,
                    'max_consecutive_failures': metrics.max_consecutive_failures,
                }
            }
        return None
    
    def get_all_circuit_status(self) -> Dict[str, Any]:
        """获取所有熔断器状态"""
        return self._circuit_registry.get_overall_health()
    
    def get_rust_extension_status(self) -> Dict[str, Any]:
        """获取Rust扩展状态"""
        extensions = self.rust_extension_loader.get_loaded_extensions()
        
        result = {}
        for name, info in extensions.items():
            result[name] = {
                'is_whitelisted': info.is_whitelisted,
                'is_loaded': info.is_loaded,
                'loaded_time': info.loaded_time,
                'exported_functions': info.exported_functions,
                'load_error': info.load_error
            }
        
        return result
    
    def create_decorator(self,
                         wasm_module_path: Optional[str] = None,
                         rust_extension_name: Optional[str] = None,
                         priority: TaskPriority = TaskPriority.NORMAL,
                         fallback: Optional[Callable] = None):
        """创建装饰器"""
        def decorator(func: Callable) -> Callable:
            async def wrapper(*args, **kwargs):
                return await self.offload(
                    func,
                    *args,
                    wasm_module_path=wasm_module_path,
                    rust_extension_name=rust_extension_name,
                    priority=priority,
                    fallback=fallback,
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
            },
            'circuit_breakers': self.get_all_circuit_status(),
            'rust_extensions': self.get_rust_extension_status()
        }


_offloader: Optional[SecureTaskOffloader] = None


def get_task_offloader() -> SecureTaskOffloader:
    """获取任务卸载器实例"""
    global _offloader
    if _offloader is None:
        _offloader = SecureTaskOffloader()
    return _offloader
