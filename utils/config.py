"""
系统配置模块
"""
import os
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional, Dict, Any


class SerializationProtocol(Enum):
    """序列化协议"""
    CBOR = "cbor"
    MSGPACK = "msgpack"
    JSON = "json"


class CircuitBreakerState(Enum):
    """熔断器状态"""
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class DigitalTwinConfig:
    """数字孪生配置"""
    max_simulated_containers: int = 100
    simulation_timeout_seconds: float = 60.0
    enable_detailed_monitoring: bool = True
    metrics_collection_interval: float = 1.0


@dataclass
class TrafficSimulationConfig:
    """流量模拟配置"""
    concurrent_requests_max: int = 10000
    request_rate_per_second: int = 1000
    simulated_network_latency_min_ms: int = 1
    simulated_network_latency_max_ms: int = 100
    variable_payload_sizes: List[int] = field(default_factory=lambda: [64, 256, 1024, 4096])


@dataclass
class MLDeadlockConfig:
    """死锁预测机器学习配置"""
    model_type: str = "ensemble"
    training_data_path: Optional[str] = None
    prediction_threshold: float = 0.7
    enable_online_learning: bool = True
    feature_extraction_window_seconds: float = 10.0


@dataclass
class SelfHealingConfig:
    """自愈性热更新配置"""
    enable_bytecode_patching: bool = True
    patching_timeout_seconds: float = 30.0
    max_patch_attempts: int = 3
    enable_rollback: bool = True
    monitoring_interval_seconds: float = 2.0


@dataclass
class CircuitBreakerConfig:
    """熔断器配置"""
    enabled: bool = True
    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0
    success_threshold_in_half_open: int = 3
    timeout_seconds: float = 10.0
    ignore_exceptions: List[str] = field(default_factory=list)


@dataclass
class SecurityConfig:
    """安全配置"""
    serialization_protocol: SerializationProtocol = SerializationProtocol.CBOR
    enable_strict_type_checking: bool = True
    allow_unsafe_types: bool = False
    
    allowed_wasm_types: List[str] = field(default_factory=lambda: [
        'int', 'float', 'bool', 'bytes', 'str', 'list[int]', 'list[float]'
    ])


@dataclass
class RustExtensionConfig:
    """Rust扩展配置"""
    preload_enabled: bool = True
    runtime_dynamic_import_allowed: bool = False
    
    whitelist_extensions: List[str] = field(default_factory=list)
    extension_configs: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    
    max_extension_memory_mb: int = 512
    enable_extension_sandbox: bool = True


@dataclass
class OffloadingConfig:
    """任务卸载配置"""
    enable_wasm_offloading: bool = True
    enable_rust_offloading: bool = True
    wasm_runtime_path: Optional[str] = None
    rust_extension_path: Optional[str] = None
    computational_threshold_ms: float = 100.0
    offloading_policy: str = "automatic"
    
    security: SecurityConfig = field(default_factory=SecurityConfig)
    rust_extension: RustExtensionConfig = field(default_factory=RustExtensionConfig)
    circuit_breaker: CircuitBreakerConfig = field(default_factory=CircuitBreakerConfig)


@dataclass
class SystemConfig:
    """系统整体配置"""
    digital_twin: DigitalTwinConfig = field(default_factory=DigitalTwinConfig)
    traffic_simulation: TrafficSimulationConfig = field(default_factory=TrafficSimulationConfig)
    ml_deadlock: MLDeadlockConfig = field(default_factory=MLDeadlockConfig)
    self_healing: SelfHealingConfig = field(default_factory=SelfHealingConfig)
    offloading: OffloadingConfig = field(default_factory=OffloadingConfig)
    
    log_level: str = "INFO"
    enable_profiling: bool = False
    profiling_interval_seconds: float = 5.0


def load_config() -> SystemConfig:
    """加载系统配置"""
    config = SystemConfig()
    
    if os.environ.get("DT_MAX_CONTAINERS"):
        config.digital_twin.max_simulated_containers = int(os.environ["DT_MAX_CONTAINERS"])
    
    if os.environ.get("TS_MAX_REQUESTS"):
        config.traffic_simulation.concurrent_requests_max = int(os.environ["TS_MAX_REQUESTS"])
    
    if os.environ.get("LOG_LEVEL"):
        config.log_level = os.environ["LOG_LEVEL"]
    
    if os.environ.get("SERIALIZATION_PROTOCOL"):
        protocol_str = os.environ["SERIALIZATION_PROTOCOL"].upper()
        config.offloading.security.serialization_protocol = SerializationProtocol[protocol_str]
    
    if os.environ.get("RUST_EXTENSION_WHITELIST"):
        whitelist_str = os.environ["RUST_EXTENSION_WHITELIST"]
        config.offloading.rust_extension.whitelist_extensions = [
            x.strip() for x in whitelist_str.split(",")
        ]
    
    if os.environ.get("CIRCUIT_BREAKER_FAILURE_THRESHOLD"):
        config.offloading.circuit_breaker.failure_threshold = int(
            os.environ["CIRCUIT_BREAKER_FAILURE_THRESHOLD"]
        )
    
    if os.environ.get("CIRCUIT_BREAKER_RECOVERY_TIMEOUT"):
        config.offloading.circuit_breaker.recovery_timeout_seconds = float(
            os.environ["CIRCUIT_BREAKER_RECOVERY_TIMEOUT"]
        )
    
    return config
