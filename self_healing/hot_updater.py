"""
自愈性热更新模块 - 字节码动态修补
"""
import asyncio
import dis
import importlib
import inspect
import sys
import time
import types
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from uuid import uuid4

from utils.config import load_config, SelfHealingConfig
from utils.logger import get_logger


class PatchStatus(Enum):
    """补丁状态"""
    PENDING = "pending"
    APPLYING = "applying"
    APPLIED = "applied"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


class PatchType(Enum):
    """补丁类型"""
    BYTECODE_PATCH = "bytecode_patch"
    FUNCTION_REPLACEMENT = "function_replacement"
    MODULE_RELOAD = "module_reload"
    EXCEPTION_HANDLER = "exception_handler"


@dataclass
class PatchInfo:
    """补丁信息"""
    patch_id: str = field(default_factory=lambda: str(uuid4()))
    patch_type: PatchType = PatchType.BYTECODE_PATCH
    target_module: Optional[str] = None
    target_function: Optional[str] = None
    target_class: Optional[str] = None
    
    original_code: Optional[Any] = None
    patched_code: Optional[Any] = None
    
    created_time: float = field(default_factory=time.time)
    applied_time: Optional[float] = None
    status: PatchStatus = PatchStatus.PENDING
    
    error_message: Optional[str] = None
    rollback_available: bool = True
    
    patch_metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ExceptionEvent:
    """异常事件"""
    event_id: str = field(default_factory=lambda: str(uuid4()))
    timestamp: float = field(default_factory=time.time)
    
    exception_type: str = ""
    exception_message: str = ""
    stack_trace: List[str] = field(default_factory=list)
    
    module_name: Optional[str] = None
    function_name: Optional[str] = None
    line_number: Optional[int] = None
    
    context: Dict[str, Any] = field(default_factory=dict)
    resolved: bool = False
    resolution_method: Optional[str] = None


class BytecodeAnalyzer:
    """字节码分析器"""
    
    def __init__(self):
        self.logger = get_logger("BytecodeAnalyzer")
    
    def analyze_function(self, func: Callable) -> Dict[str, Any]:
        """分析函数字节码"""
        if not callable(func):
            raise ValueError("Expected a callable function")
        
        code_obj = func.__code__
        
        analysis = {
            'function_name': func.__name__,
            'filename': code_obj.co_filename,
            'first_line': code_obj.co_firstlineno,
            'arg_count': code_obj.co_argcount,
            'posonly_arg_count': code_obj.co_posonlyargcount,
            'kwonly_arg_count': code_obj.co_kwonlyargcount,
            'local_vars': list(code_obj.co_varnames),
            'consts': list(code_obj.co_consts),
            'names': list(code_obj.co_names),
            'free_vars': list(code_obj.co_freevars),
            'cell_vars': list(code_obj.co_cellvars),
        }
        
        instructions = []
        for instr in dis.get_instructions(code_obj):
            instructions.append({
                'offset': instr.offset,
                'opname': instr.opname,
                'arg': instr.arg,
                'argval': instr.argval,
                'argrepr': instr.argrepr,
                'line_number': instr.starts_line
            })
        
        analysis['instructions'] = instructions
        analysis['instruction_count'] = len(instructions)
        
        return analysis
    
    def find_exception_handlers(self, func: Callable) -> List[Dict[str, Any]]:
        """查找异常处理器"""
        code_obj = func.__code__
        handlers = []
        
        for instr in dis.get_instructions(code_obj):
            if instr.opname in ['SETUP_FINALLY', 'SETUP_WITH']:
                handlers.append({
                    'type': instr.opname,
                    'offset': instr.offset,
                    'target_offset': instr.arg,
                    'line_number': instr.starts_line
                })
        
        return handlers
    
    def identify_problematic_patterns(self, func: Callable) -> List[Dict[str, Any]]:
        """识别有问题的代码模式"""
        patterns = []
        code_obj = func.__code__
        
        instructions = list(dis.get_instructions(code_obj))
        
        for i, instr in enumerate(instructions):
            if instr.opname == 'POP_TOP':
                if i > 0 and instructions[i-1].opname in ['CALL_FUNCTION', 'CALL_METHOD']:
                    patterns.append({
                        'type': 'ignored_return_value',
                        'offset': instr.offset,
                        'line_number': instr.starts_line,
                        'description': 'Return value from function call is being ignored'
                    })
            
            if instr.opname == 'SETUP_FINALLY':
                patterns.append({
                    'type': 'exception_handler',
                    'offset': instr.offset,
                    'line_number': instr.starts_line,
                    'description': 'Exception handler found'
                })
        
        return patterns


class BytecodePatcher:
    """字节码修补器"""
    
    def __init__(self):
        self.logger = get_logger("BytecodePatcher")
        self.patched_functions: Dict[str, Any] = {}
        self.original_functions: Dict[str, Any] = {}
    
    def create_wrapper_function(self, 
                                original_func: Callable,
                                pre_hook: Optional[Callable] = None,
                                post_hook: Optional[Callable] = None,
                                exception_handler: Optional[Callable] = None) -> Callable:
        """创建包装函数"""
        func_name = original_func.__name__
        func_id = f"{original_func.__module__}.{func_name}"
        
        self.original_functions[func_id] = original_func
        
        def wrapper(*args, **kwargs):
            try:
                if pre_hook:
                    pre_hook(original_func, args, kwargs)
                
                result = original_func(*args, **kwargs)
                
                if post_hook:
                    result = post_hook(original_func, args, kwargs, result)
                
                return result
                
            except Exception as e:
                if exception_handler:
                    return exception_handler(original_func, args, kwargs, e)
                raise
        
        wrapper.__name__ = f"patched_{func_name}"
        wrapper.__doc__ = original_func.__doc__
        wrapper.__module__ = original_func.__module__
        
        self.patched_functions[func_id] = wrapper
        
        return wrapper
    
    def patch_by_replacement(self, 
                             module_name: str,
                             function_name: str,
                             new_function: Callable) -> PatchInfo:
        """通过替换修补函数"""
        patch_info = PatchInfo(
            patch_type=PatchType.FUNCTION_REPLACEMENT,
            target_module=module_name,
            target_function=function_name
        )
        
        try:
            module = importlib.import_module(module_name)
            original_func = getattr(module, function_name)
            
            patch_info.original_code = original_func
            patch_info.patched_code = new_function
            
            func_id = f"{module_name}.{function_name}"
            self.original_functions[func_id] = original_func
            
            setattr(module, function_name, new_function)
            self.patched_functions[func_id] = new_function
            
            patch_info.applied_time = time.time()
            patch_info.status = PatchStatus.APPLIED
            
            self.logger.info(f"Successfully patched function: {module_name}.{function_name}")
            
        except Exception as e:
            patch_info.status = PatchStatus.FAILED
            patch_info.error_message = str(e)
            self.logger.error(f"Failed to patch function: {e}")
        
        return patch_info
    
    def rollback_patch(self, patch_info: PatchInfo) -> bool:
        """回滚补丁"""
        if not patch_info.rollback_available:
            self.logger.warning(f"Rollback not available for patch: {patch_info.patch_id}")
            return False
        
        try:
            func_id = f"{patch_info.target_module}.{patch_info.target_function}"
            
            if func_id in self.original_functions:
                original_func = self.original_functions[func_id]
                
                module = importlib.import_module(patch_info.target_module)
                setattr(module, patch_info.target_function, original_func)
                
                if func_id in self.patched_functions:
                    del self.patched_functions[func_id]
                
                patch_info.status = PatchStatus.ROLLED_BACK
                
                self.logger.info(f"Successfully rolled back patch: {patch_info.patch_id}")
                return True
            else:
                self.logger.warning(f"Original function not found for rollback: {func_id}")
                return False
                
        except Exception as e:
            self.logger.error(f"Rollback failed: {e}")
            return False
    
    def create_exception_handling_patch(self, 
                                         original_func: Callable,
                                         fallback_value: Any = None,
                                         retry_count: int = 0) -> Callable:
        """创建异常处理补丁"""
        
        def exception_handler(func, args, kwargs, exception):
            self.logger.warning(
                f"Exception caught in {func.__name__}: {exception}",
                args=args,
                kwargs=kwargs
            )
            
            if retry_count > 0:
                for attempt in range(retry_count):
                    try:
                        self.logger.info(f"Retry attempt {attempt + 1}/{retry_count}")
                        return func(*args, **kwargs)
                    except Exception as e:
                        if attempt == retry_count - 1:
                            self.logger.error(f"All retries failed: {e}")
            
            return fallback_value
        
        return self.create_wrapper_function(
            original_func,
            exception_handler=exception_handler
        )


class SelfHealingOrchestrator:
    """自愈性编排器"""
    
    def __init__(self):
        self.config = load_config()
        self.healing_config = self.config.self_healing
        self.logger = get_logger("SelfHealingOrchestrator")
        
        self.bytecode_analyzer = BytecodeAnalyzer()
        self.bytecode_patcher = BytecodePatcher()
        
        self.patch_history: Dict[str, PatchInfo] = {}
        self.exception_history: List[ExceptionEvent] = []
        
        self._is_monitoring = False
        self._monitoring_task: Optional[asyncio.Task] = None
        
        self._healing_strategies: Dict[str, Callable] = {
            'exception_wrapper': self._apply_exception_wrapper,
            'function_reload': self._apply_function_reload,
            'fallback_value': self._apply_fallback_value,
        }
    
    def capture_exception(self, 
                          exception: Exception,
                          context: Optional[Dict[str, Any]] = None) -> ExceptionEvent:
        """捕获异常"""
        import traceback
        
        exc_type = type(exception).__name__
        exc_message = str(exception)
        stack_trace = traceback.format_exception(
            type(exception), exception, exception.__traceback__
        )
        
        tb = exception.__traceback__
        module_name = None
        function_name = None
        line_number = None
        
        if tb:
            while tb.tb_next:
                tb = tb.tb_next
            frame = tb.tb_frame
            module_name = frame.f_globals.get('__name__')
            function_name = frame.f_code.co_name
            line_number = tb.tb_lineno
        
        event = ExceptionEvent(
            exception_type=exc_type,
            exception_message=exc_message,
            stack_trace=stack_trace,
            module_name=module_name,
            function_name=function_name,
            line_number=line_number,
            context=context or {}
        )
        
        self.exception_history.append(event)
        
        self.logger.error(
            f"Exception captured: {exc_type}: {exc_message}",
            module=module_name,
            function=function_name,
            line=line_number
        )
        
        return event
    
    async def diagnose_and_heal(self, event: ExceptionEvent) -> bool:
        """诊断并自愈"""
        self.logger.info(f"Starting diagnosis for exception: {event.event_id}")
        
        if event.module_name and event.function_name:
            strategy = self._select_healing_strategy(event)
            
            if strategy:
                try:
                    success = await strategy(event)
                    event.resolved = success
                    
                    if success:
                        event.resolution_method = strategy.__name__
                        self.logger.info(f"Successfully healed exception: {event.event_id}")
                    else:
                        self.logger.warning(f"Healing failed for exception: {event.event_id}")
                    
                    return success
                    
                except Exception as e:
                    self.logger.error(f"Healing strategy failed: {e}")
        
        return False
    
    def _select_healing_strategy(self, event: ExceptionEvent) -> Optional[Callable]:
        """选择自愈策略"""
        if 'TimeoutError' in event.exception_type:
            return self._healing_strategies['exception_wrapper']
        elif 'ValueError' in event.exception_type:
            return self._healing_strategies['fallback_value']
        elif 'ImportError' in event.exception_type:
            return self._healing_strategies['function_reload']
        
        return self._healing_strategies['exception_wrapper']
    
    async def _apply_exception_wrapper(self, event: ExceptionEvent) -> bool:
        """应用异常包装器"""
        if not event.module_name or not event.function_name:
            return False
        
        try:
            module = importlib.import_module(event.module_name)
            original_func = getattr(module, event.function_name, None)
            
            if not original_func or not callable(original_func):
                return False
            
            patched_func = self.bytecode_patcher.create_exception_handling_patch(
                original_func,
                fallback_value=None,
                retry_count=2
            )
            
            patch_info = self.bytecode_patcher.patch_by_replacement(
                event.module_name,
                event.function_name,
                patched_func
            )
            
            self.patch_history[patch_info.patch_id] = patch_info
            
            return patch_info.status == PatchStatus.APPLIED
            
        except Exception as e:
            self.logger.error(f"Failed to apply exception wrapper: {e}")
            return False
    
    async def _apply_function_reload(self, event: ExceptionEvent) -> bool:
        """应用函数重载"""
        if not event.module_name:
            return False
        
        try:
            module = importlib.import_module(event.module_name)
            importlib.reload(module)
            
            self.logger.info(f"Module reloaded: {event.module_name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to reload module: {e}")
            return False
    
    async def _apply_fallback_value(self, event: ExceptionEvent) -> bool:
        """应用回退值"""
        return await self._apply_exception_wrapper(event)
    
    async def start_health_monitoring(self, 
                                        check_interval_seconds: float = 2.0,
                                        exception_handler: Optional[Callable] = None):
        """启动健康监控"""
        self._is_monitoring = True
        self.logger.info(f"Starting health monitoring (interval: {check_interval_seconds}s)")
        
        async def monitoring_loop():
            while self._is_monitoring:
                try:
                    await asyncio.sleep(check_interval_seconds)
                    
                except Exception as e:
                    self.logger.error(f"Health monitoring error: {e}")
        
        self._monitoring_task = asyncio.create_task(monitoring_loop())
    
    def stop_health_monitoring(self):
        """停止健康监控"""
        self._is_monitoring = False
        if self._monitoring_task:
            self._monitoring_task.cancel()
        self.logger.info("Health monitoring stopped")
    
    def apply_patch(self, 
                    module_name: str,
                    function_name: str,
                    new_function: Callable) -> PatchInfo:
        """应用补丁"""
        patch_info = self.bytecode_patcher.patch_by_replacement(
            module_name, function_name, new_function
        )
        
        self.patch_history[patch_info.patch_id] = patch_info
        
        return patch_info
    
    def rollback_patch(self, patch_id: str) -> bool:
        """回滚补丁"""
        if patch_id not in self.patch_history:
            self.logger.warning(f"Patch not found: {patch_id}")
            return False
        
        patch_info = self.patch_history[patch_id]
        return self.bytecode_patcher.rollback_patch(patch_info)
    
    def get_health_status(self) -> Dict[str, Any]:
        """获取健康状态"""
        total_exceptions = len(self.exception_history)
        resolved_exceptions = sum(1 for e in self.exception_history if e.resolved)
        
        total_patches = len(self.patch_history)
        applied_patches = sum(
            1 for p in self.patch_history.values() 
            if p.status == PatchStatus.APPLIED
        )
        failed_patches = sum(
            1 for p in self.patch_history.values() 
            if p.status == PatchStatus.FAILED
        )
        
        return {
            'monitoring_active': self._is_monitoring,
            'exceptions': {
                'total': total_exceptions,
                'resolved': resolved_exceptions,
                'unresolved': total_exceptions - resolved_exceptions,
                'resolution_rate': resolved_exceptions / total_exceptions if total_exceptions > 0 else 0.0
            },
            'patches': {
                'total': total_patches,
                'applied': applied_patches,
                'failed': failed_patches,
                'rolled_back': sum(
                    1 for p in self.patch_history.values() 
                    if p.status == PatchStatus.ROLLED_BACK
                )
            },
            'healing_strategies_available': list(self._healing_strategies.keys())
        }


_healing_orchestrator: Optional[SelfHealingOrchestrator] = None


def get_healing_orchestrator() -> SelfHealingOrchestrator:
    """获取自愈性编排器实例"""
    global _healing_orchestrator
    if _healing_orchestrator is None:
        _healing_orchestrator = SelfHealingOrchestrator()
    return _healing_orchestrator
