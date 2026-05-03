"""
安全序列化模块 - 用于WASM通信的类型安全序列化
"""
import json
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple, Union, get_origin, get_args
from uuid import UUID

from utils.config import SerializationProtocol, SecurityConfig
from utils.logger import get_logger

try:
    import cbor2
    CBOR_AVAILABLE = True
except ImportError:
    CBOR_AVAILABLE = False

try:
    import msgpack
    MSGPACK_AVAILABLE = True
except ImportError:
    MSGPACK_AVAILABLE = False


class ValidationError(Exception):
    """类型验证错误"""
    pass


class BaseType(ABC):
    """基础类型抽象类"""
    
    @abstractmethod
    def validate(self, value: Any) -> bool:
        """验证值是否符合类型"""
        pass
    
    @abstractmethod
    def serialize(self, value: Any) -> Any:
        """序列化值"""
        pass
    
    @abstractmethod
    def deserialize(self, value: Any) -> Any:
        """反序列化值"""
        pass


class IntType(BaseType):
    """整数类型"""
    
    def __init__(self, min_value: Optional[int] = None, max_value: Optional[int] = None):
        self.min_value = min_value
        self.max_value = max_value
    
    def validate(self, value: Any) -> bool:
        if not isinstance(value, int) or isinstance(value, bool):
            return False
        if self.min_value is not None and value < self.min_value:
            return False
        if self.max_value is not None and value > self.max_value:
            return False
        return True
    
    def serialize(self, value: Any) -> int:
        return int(value)
    
    def deserialize(self, value: Any) -> int:
        if isinstance(value, float) and value.is_integer():
            return int(value)
        return int(value)


class FloatType(BaseType):
    """浮点数类型"""
    
    def validate(self, value: Any) -> bool:
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    
    def serialize(self, value: Any) -> float:
        return float(value)
    
    def deserialize(self, value: Any) -> float:
        return float(value)


class BoolType(BaseType):
    """布尔类型"""
    
    def validate(self, value: Any) -> bool:
        return isinstance(value, bool)
    
    def serialize(self, value: Any) -> bool:
        return bool(value)
    
    def deserialize(self, value: Any) -> bool:
        return bool(value)


class BytesType(BaseType):
    """字节类型"""
    
    def __init__(self, max_length: Optional[int] = None):
        self.max_length = max_length
    
    def validate(self, value: Any) -> bool:
        if not isinstance(value, (bytes, bytearray)):
            return False
        if self.max_length is not None and len(value) > self.max_length:
            return False
        return True
    
    def serialize(self, value: Any) -> bytes:
        if isinstance(value, bytearray):
            return bytes(value)
        return value
    
    def deserialize(self, value: Any) -> bytes:
        if isinstance(value, bytearray):
            return bytes(value)
        return value


class StringType(BaseType):
    """字符串类型"""
    
    def __init__(self, max_length: Optional[int] = None, allowed_chars: Optional[str] = None):
        self.max_length = max_length
        self.allowed_chars = allowed_chars
    
    def validate(self, value: Any) -> bool:
        if not isinstance(value, str):
            return False
        if self.max_length is not None and len(value) > self.max_length:
            return False
        if self.allowed_chars is not None:
            for c in value:
                if c not in self.allowed_chars:
                    return False
        return True
    
    def serialize(self, value: Any) -> str:
        return str(value)
    
    def deserialize(self, value: Any) -> str:
        return str(value)


class ListType(BaseType):
    """列表类型"""
    
    def __init__(self, element_type: BaseType, max_length: Optional[int] = None):
        self.element_type = element_type
        self.max_length = max_length
    
    def validate(self, value: Any) -> bool:
        if not isinstance(value, (list, tuple)):
            return False
        if self.max_length is not None and len(value) > self.max_length:
            return False
        for item in value:
            if not self.element_type.validate(item):
                return False
        return True
    
    def serialize(self, value: Any) -> List[Any]:
        return [self.element_type.serialize(item) for item in value]
    
    def deserialize(self, value: Any) -> List[Any]:
        return [self.element_type.deserialize(item) for item in value]


class DictType(BaseType):
    """字典类型 - 仅用于特定安全场景"""
    
    def __init__(self, key_type: BaseType, value_type: BaseType, 
                 max_keys: Optional[int] = None):
        self.key_type = key_type
        self.value_type = value_type
        self.max_keys = max_keys
    
    def validate(self, value: Any) -> bool:
        if not isinstance(value, dict):
            return False
        if self.max_keys is not None and len(value) > self.max_keys:
            return False
        for k, v in value.items():
            if not self.key_type.validate(k):
                return False
            if not self.value_type.validate(v):
                return False
        return True
    
    def serialize(self, value: Any) -> Dict[Any, Any]:
        return {
            self.key_type.serialize(k): self.value_type.serialize(v)
            for k, v in value.items()
        }
    
    def deserialize(self, value: Any) -> Dict[Any, Any]:
        return {
            self.key_type.deserialize(k): self.value_type.deserialize(v)
            for k, v in value.items()
        }


class TypeRegistry:
    """类型注册表"""
    
    _INSTANCE: Optional['TypeRegistry'] = None
    
    def __init__(self):
        self._types: Dict[str, BaseType] = {}
        self._type_hint_map: Dict[str, str] = {}
        self._register_default_types()
    
    @classmethod
    def instance(cls) -> 'TypeRegistry':
        """获取单例实例"""
        if cls._INSTANCE is None:
            cls._INSTANCE = TypeRegistry()
        return cls._INSTANCE
    
    def _register_default_types(self):
        """注册默认类型"""
        self.register_type('int', IntType())
        self.register_type('float', FloatType())
        self.register_type('bool', BoolType())
        self.register_type('bytes', BytesType())
        self.register_type('str', StringType())
        self.register_type('list[int]', ListType(IntType()))
        self.register_type('list[float]', ListType(FloatType()))
        self.register_type('list[str]', ListType(StringType()))
        self.register_type('list[bytes]', ListType(BytesType()))
    
    def register_type(self, name: str, type_instance: BaseType):
        """注册类型"""
        self._types[name] = type_instance
        self.logger = get_logger("TypeRegistry")
        self.logger.debug(f"Registered type: {name}")
    
    def get_type(self, name: str) -> Optional[BaseType]:
        """获取类型"""
        return self._types.get(name)
    
    def validate_value(self, value: Any, type_name: str) -> Tuple[bool, Optional[str]]:
        """验证值"""
        type_instance = self.get_type(type_name)
        if type_instance is None:
            return False, f"Unknown type: {type_name}"
        
        try:
            valid = type_instance.validate(value)
            if not valid:
                return False, f"Value {repr(value)} does not match type {type_name}"
            return True, None
        except Exception as e:
            return False, f"Validation error: {e}"
    
    def get_registered_types(self) -> List[str]:
        """获取已注册的类型"""
        return list(self._types.keys())


class SecureSerializer:
    """安全序列化器"""
    
    def __init__(self, 
                 protocol: SerializationProtocol = SerializationProtocol.CBOR,
                 allowed_types: Optional[List[str]] = None,
                 strict_mode: bool = True):
        self.protocol = protocol
        self.strict_mode = strict_mode
        self.type_registry = TypeRegistry.instance()
        self.logger = get_logger("SecureSerializer")
        
        if allowed_types is None:
            allowed_types = [
                'int', 'float', 'bool', 'bytes', 'str',
                'list[int]', 'list[float]', 'list[str]', 'list[bytes]'
            ]
        self.allowed_types = set(allowed_types)
        
        self._validate_protocol_availability()
    
    def _validate_protocol_availability(self):
        """验证协议可用性"""
        if self.protocol == SerializationProtocol.CBOR and not CBOR_AVAILABLE:
            self.logger.warning("CBOR not available, falling back to JSON")
            self.protocol = SerializationProtocol.JSON
        elif self.protocol == SerializationProtocol.MSGPACK and not MSGPACK_AVAILABLE:
            self.logger.warning("MessagePack not available, falling back to JSON")
            self.protocol = SerializationProtocol.JSON
    
    def validate_and_prepare(self, 
                              args: tuple,
                              expected_types: Optional[List[str]] = None) -> Tuple[List[Any], List[str]]:
        """验证并准备参数"""
        prepared_args = []
        actual_types = []
        
        for i, arg in enumerate(args):
            type_name = self._detect_type(arg)
            
            if self.strict_mode:
                if type_name not in self.allowed_types:
                    raise ValidationError(
                        f"Argument {i} has type {type_name} which is not allowed. "
                        f"Allowed types: {self.allowed_types}"
                    )
                
                if expected_types and i < len(expected_types):
                    expected_type = expected_types[i]
                    if type_name != expected_type and not self._is_type_compatible(type_name, expected_type):
                        raise ValidationError(
                            f"Argument {i} type mismatch: expected {expected_type}, got {type_name}"
                        )
            
            type_instance = self.type_registry.get_type(type_name)
            if type_instance:
                if not type_instance.validate(arg):
                    raise ValidationError(
                        f"Argument {i} validation failed for type {type_name}"
                    )
                prepared_arg = type_instance.serialize(arg)
            else:
                prepared_arg = arg
            
            prepared_args.append(prepared_arg)
            actual_types.append(type_name)
        
        return prepared_args, actual_types
    
    def _detect_type(self, value: Any) -> str:
        """检测值的类型"""
        if isinstance(value, bool):
            return 'bool'
        elif isinstance(value, int):
            return 'int'
        elif isinstance(value, float):
            return 'float'
        elif isinstance(value, bytes) or isinstance(value, bytearray):
            return 'bytes'
        elif isinstance(value, str):
            return 'str'
        elif isinstance(value, (list, tuple)):
            if not value:
                return 'list[int]'
            
            first_type = self._detect_type(value[0])
            
            if first_type == 'int':
                return 'list[int]'
            elif first_type == 'float':
                return 'list[float]'
            elif first_type == 'str':
                return 'list[str]'
            elif first_type == 'bytes':
                return 'list[bytes]'
            
            return 'list[str]'
        else:
            type_name = type(value).__name__
            if self.strict_mode:
                raise ValidationError(
                    f"Unsupported type: {type_name}. "
                    f"Only basic types (int, float, bool, str, bytes, list) are allowed for WASM."
                )
            return type_name
    
    def _is_type_compatible(self, actual: str, expected: str) -> bool:
        """检查类型兼容性"""
        if actual == expected:
            return True
        
        if expected == 'list[int]' and actual in ['list[float]']:
            return True
        
        if expected == 'float' and actual == 'int':
            return True
        
        return False
    
    def serialize(self, data: Any) -> bytes:
        """序列化数据"""
        if self.protocol == SerializationProtocol.CBOR:
            return cbor2.dumps(data)
        elif self.protocol == SerializationProtocol.MSGPACK:
            return msgpack.dumps(data, use_bin_type=True)
        else:
            def default_handler(obj):
                if isinstance(obj, bytes):
                    return list(obj)
                raise TypeError(f"Object of type {type(obj)} is not JSON serializable")
            
            return json.dumps(data, default=default_handler).encode('utf-8')
    
    def deserialize(self, data: bytes) -> Any:
        """反序列化数据"""
        if self.protocol == SerializationProtocol.CBOR:
            return cbor2.loads(data)
        elif self.protocol == SerializationProtocol.MSGPACK:
            return msgpack.loads(data, raw=False)
        else:
            return json.loads(data.decode('utf-8'))
    
    def prepare_wasm_args(self,
                          args: tuple,
                          expected_types: Optional[List[str]] = None) -> Tuple[List[Any], bytes]:
        """
        准备WASM参数 - 类型安全的参数准备
        返回: (转换后的参数列表, 序列化的元数据字节)
        """
        prepared_args, actual_types = self.validate_and_prepare(args, expected_types)
        
        metadata = {
            'types': actual_types,
            'count': len(prepared_args),
            'protocol': self.protocol.value
        }
        metadata_bytes = self.serialize(metadata)
        
        self.logger.debug(
            f"Prepared {len(prepared_args)} WASM arguments: types={actual_types}"
        )
        
        return prepared_args, metadata_bytes


_secure_serializer: Optional[SecureSerializer] = None


def get_secure_serializer(protocol: Optional[SerializationProtocol] = None) -> SecureSerializer:
    """获取安全序列化器实例"""
    global _secure_serializer
    
    if _secure_serializer is None:
        from utils.config import load_config
        config = load_config()
        if protocol is None:
            protocol = config.offloading.security.serialization_protocol
        _secure_serializer = SecureSerializer(
            protocol=protocol,
            allowed_types=config.offloading.security.allowed_wasm_types,
            strict_mode=config.offloading.security.enable_strict_type_checking
        )
    
    return _secure_serializer
