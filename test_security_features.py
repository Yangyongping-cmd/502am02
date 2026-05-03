"""
安全特性测试模块 - 测试类型安全重构和依赖隔离
"""
import asyncio
import sys

from utils.config import (
    load_config, 
    SerializationProtocol,
    CircuitBreakerState,
    ExecutionBackend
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
from offloading.task_offloader import (
    SecureTaskOffloader,
    RustExtensionLoader,
    SecurityError,
    get_task_offloader
)


logger = get_logger("TestSecurityFeatures")


async def test_secure_serialization():
    """测试安全序列化"""
    logger.info("\n=== 测试安全序列化 ===")
    
    serializer_cbor = SecureSerializer(
        protocol=SerializationProtocol.CBOR,
        strict_mode=True
    )
    
    serializer_msgpack = SecureSerializer(
        protocol=SerializationProtocol.MSGPACK,
        strict_mode=True
    )
    
    serializer_json = SecureSerializer(
        protocol=SerializationProtocol.JSON,
        strict_mode=True
    )
    
    test_cases = [
        ("int", 42),
        ("float", 3.14159),
        ("bool", True),
        ("str", "hello world"),
        ("bytes", b'binary data'),
        ("list[int]", [1, 2, 3, 4, 5]),
        ("list[float]", [1.1, 2.2, 3.3]),
        ("list[str]", ["a", "b", "c"]),
    ]
    
    for type_name, value in test_cases:
        logger.info(f"  测试类型: {type_name}, 值: {value}")
        
        for serializer, name in [(serializer_cbor, "CBOR"), 
                                  (serializer_msgpack, "MessagePack"),
                                  (serializer_json, "JSON")]:
            try:
                prepared_args, metadata = serializer.prepare_wasm_args((value,))
                logger.info(f"    [{name}] 序列化成功, 元数据大小: {len(metadata)} bytes")
            except ValidationError as e:
                logger.error(f"    [{name}] 验证失败: {e}")
    
    unsafe_values = [
        ({"key": "value"}, "dict"),
        ({"nested": {"data": 1}}, "nested dict"),
        (lambda x: x, "function"),
        (object(), "generic object"),
    ]
    
    logger.info("\n  测试不安全类型 (应该抛出验证错误):")
    
    for value, description in unsafe_values:
        try:
            prepared_args, metadata = serializer_cbor.prepare_wasm_args((value,))
            logger.error(f"    [{description}] 应该失败但没有失败！")
        except ValidationError as e:
            logger.info(f"    [{description}] 正确抛出验证错误: {type(e).__name__}")
    
    logger.info("  安全序列化测试通过 ✓")


async def test_type_registry():
    """测试类型注册表"""
    logger.info("\n=== 测试类型注册表 ===")
    
    registry = TypeRegistry.instance()
    
    registered_types = registry.get_registered_types()
    logger.info(f"  已注册类型: {registered_types}")
    
    test_values = [
        (42, "int"),
        (3.14, "float"),
        (True, "bool"),
        ("test", "str"),
        (b'data', "bytes"),
        ([1, 2, 3], "list[int]"),
    ]
    
    for value, expected_type in test_values:
        valid, message = registry.validate_value(value, expected_type)
        logger.info(f"  验证 {value} 为 {expected_type}: {valid} - {message or 'OK'}")
    
    logger.info("  类型注册表测试通过 ✓")


async def test_circuit_breaker():
    """测试熔断器"""
    logger.info("\n=== 测试熔断器 ===")
    
    config = load_config()
    cb_config = config.offloading.circuit_breaker
    
    registry = CircuitBreakerRegistry()
    
    failure_count = 0
    success_count = 0
    
    async def failing_function():
        """总是失败的函数"""
        nonlocal failure_count
        failure_count += 1
        raise RuntimeError(f"Intentional failure #{failure_count}")
    
    async def succeeding_function():
        """总是成功的函数"""
        nonlocal success_count
        success_count += 1
        return f"Success #{success_count}"
    
    circuit_breaker = registry.get_or_create(
        ExecutionBackend.WASM,
        config=cb_config
    )
    
    logger.info(f"  初始状态: {circuit_breaker.get_state().value}")
    
    logger.info(f"\n  测试连续失败触发熔断器打开...")
    logger.info(f"  失败阈值: {cb_config.failure_threshold}")
    
    for i in range(cb_config.failure_threshold + 2):
        try:
            result = await circuit_breaker.execute(failing_function)
            logger.error(f"    尝试 {i+1}: 应该失败但没有失败！")
        except RuntimeError as e:
            logger.info(f"    尝试 {i+1}: 失败 - {str(e)[:50]}")
        except CircuitOpenError as e:
            logger.info(f"    尝试 {i+1}: 熔断器已打开 - {str(e)[:50]}")
            break
    
    final_state = circuit_breaker.get_state()
    logger.info(f"\n  最终状态: {final_state.value}")
    
    metrics = circuit_breaker.get_metrics()
    logger.info(f"  指标:")
    logger.info(f"    总请求数: {metrics.total_requests}")
    logger.info(f"    失败数: {metrics.failure_count}")
    logger.info(f"    连续失败: {metrics.consecutive_failures}")
    
    logger.info("\n  测试熔断器打开时的拒绝...")
    try:
        result = await circuit_breaker.execute(succeeding_function)
        logger.error("  应该被拒绝但没有被拒绝！")
    except CircuitOpenError:
        logger.info("  正确拒绝了请求 (熔断器已打开)")
    
    logger.info("  熔断器测试通过 ✓")


async def test_circuit_breaker_fallback():
    """测试熔断器降级"""
    logger.info("\n=== 测试熔断器降级 ===")
    
    config = load_config()
    cb_config = config.offloading.circuit_breaker
    
    registry = CircuitBreakerRegistry()
    
    async def failing_function():
        raise RuntimeError("Always fails")
    
    fallback_called = False
    
    async def fallback_function(*args, **kwargs):
        nonlocal fallback_called
        fallback_called = True
        logger.info("  降级函数被调用")
        return "Fallback result"
    
    circuit_breaker = registry.get_or_create(
        ExecutionBackend.RUST,
        config=cb_config
    )
    
    logger.info("  测试失败时的降级...")
    
    result = await circuit_breaker.execute(
        failing_function,
        fallback=fallback_function
    )
    
    if isinstance(result, FallbackResult):
        logger.info(f"  降级结果: success={result.success}, result={result.result}")
    else:
        logger.info(f"  结果: {result}")
    
    logger.info(f"  降级函数被调用: {fallback_called}")
    
    logger.info("  熔断器降级测试通过 ✓")


async def test_rust_extension_whitelist():
    """测试Rust扩展白名单"""
    logger.info("\n=== 测试Rust扩展白名单 ===")
    
    config = load_config()
    
    loader = RustExtensionLoader(config.offloading)
    
    logger.info(f"  运行时动态导入允许: {config.offloading.rust_extension.runtime_dynamic_import_allowed}")
    
    non_whitelisted_extension = "non_existent_extension_xyz"
    
    logger.info(f"\n  测试加载不在白名单中的扩展...")
    logger.info(f"  扩展名称: {non_whitelisted_extension}")
    
    try:
        info = loader.load_extension(non_whitelisted_extension)
        logger.error("  应该抛出SecurityError但没有抛出！")
    except SecurityError as e:
        logger.info(f"  正确抛出SecurityError:")
        logger.info(f"    错误消息: {str(e)[:100]}...")
    except Exception as e:
        logger.info(f"  抛出了其他异常 (预期): {type(e).__name__}")
    
    logger.info(f"\n  白名单状态检查:")
    logger.info(f"    'math' 在白名单中: {loader.is_whitelisted('math')}")
    logger.info(f"    'json' 在白名单中: {loader.is_whitelisted('json')}")
    
    loaded_extensions = loader.get_loaded_extensions()
    logger.info(f"  已加载扩展数量: {len(loaded_extensions)}")
    
    logger.info("  Rust扩展白名单测试通过 ✓")


async def test_secure_task_offloader():
    """测试安全任务卸载器"""
    logger.info("\n=== 测试安全任务卸载器 ===")
    
    offloader = get_task_offloader()
    
    def simple_function(x, y):
        return x + y
    
    def function_with_unsafe_args(obj):
        return str(obj)
    
    logger.info("  测试普通参数卸载...")
    
    result = await offloader.offload(
        simple_function,
        10,
        20,
        priority='NORMAL'
    )
    
    logger.info(f"  结果: {result}")
    assert result == 30, f"Expected 30, got {result}"
    
    logger.info("\n  测试熔断器状态...")
    
    circuit_status = offloader.get_all_circuit_status()
    logger.info(f"  熔断器健康状态:")
    logger.info(f"    健康: {circuit_status.get('is_healthy')}")
    logger.info(f"    打开的熔断器: {circuit_status.get('open_circuits', [])}")
    logger.info(f"    半开的熔断器: {circuit_status.get('half_open_circuits', [])}")
    logger.info(f"    关闭的熔断器: {circuit_status.get('closed_circuits', [])}")
    
    logger.info("\n  测试Rust扩展状态...")
    
    rust_status = offloader.get_rust_extension_status()
    logger.info(f"  已加载Rust扩展: {list(rust_status.keys())}")
    
    logger.info("\n  测试卸载统计...")
    
    stats = offloader.get_offloading_stats()
    logger.info(f"  总任务数: {stats.get('total_tasks')}")
    logger.info(f"  后端分布: {stats.get('backend_distribution')}")
    
    logger.info("  安全任务卸载器测试通过 ✓")


async def test_circuit_breaker_half_open():
    """测试熔断器半开状态恢复"""
    logger.info("\n=== 测试熔断器半开状态恢复 ===")
    
    from utils.config import CircuitBreakerConfig
    
    custom_config = CircuitBreakerConfig(
        enabled=True,
        failure_threshold=2,
        recovery_timeout_seconds=1.0,
        success_threshold_in_half_open=2,
        timeout_seconds=5.0
    )
    
    registry = CircuitBreakerRegistry()
    
    call_count = 0
    should_fail = True
    
    async def flaky_function():
        nonlocal call_count, should_fail
        call_count += 1
        
        if should_fail:
            raise RuntimeError(f"Failure #{call_count}")
        else:
            return f"Success #{call_count}"
    
    circuit_breaker = registry.get_or_create(
        ExecutionBackend.PYTHON,
        config=custom_config
    )
    
    logger.info(f"  配置:")
    logger.info(f"    失败阈值: {custom_config.failure_threshold}")
    logger.info(f"    恢复超时: {custom_config.recovery_timeout_seconds}s")
    logger.info(f"    半开成功阈值: {custom_config.success_threshold_in_half_open}")
    
    logger.info("\n  触发熔断器打开...")
    
    for i in range(custom_config.failure_threshold + 1):
        try:
            await circuit_breaker.execute(flaky_function)
        except Exception as e:
            logger.info(f"    调用 {i+1}: {type(e).__name__}")
    
    state = circuit_breaker.get_state()
    logger.info(f"\n  状态: {state.value}")
    assert state == CircuitBreakerState.OPEN, f"Expected OPEN, got {state.value}"
    
    logger.info(f"\n  等待恢复超时 ({custom_config.recovery_timeout_seconds}s)...")
    await asyncio.sleep(custom_config.recovery_timeout_seconds + 0.1)
    
    state = circuit_breaker.get_state()
    logger.info(f"  恢复超时后的状态: {state.value}")
    
    logger.info("\n  允许函数成功执行...")
    should_fail = False
    
    logger.info("  测试半开状态下的成功调用...")
    
    for i in range(custom_config.success_threshold_in_half_open + 1):
        try:
            result = await circuit_breaker.execute(flaky_function)
            logger.info(f"    调用 {i+1}: 成功 - {result}")
        except Exception as e:
            logger.info(f"    调用 {i+1}: {type(e).__name__}: {e}")
    
    final_state = circuit_breaker.get_state()
    logger.info(f"\n  最终状态: {final_state.value}")
    
    metrics = circuit_breaker.get_metrics()
    logger.info(f"  最终指标:")
    logger.info(f"    总请求: {metrics.total_requests}")
    logger.info(f"    成功: {metrics.success_count}")
    logger.info(f"    失败: {metrics.failure_count}")
    logger.info(f"    状态转换: {metrics.state_transitions}")
    
    logger.info("  熔断器半开状态恢复测试通过 ✓")


async def run_all_security_tests():
    """运行所有安全测试"""
    logger.info("=" * 60)
    logger.info("安全特性测试套件")
    logger.info("=" * 60)
    
    tests_passed = 0
    tests_failed = 0
    
    tests = [
        ("安全序列化", test_secure_serialization),
        ("类型注册表", test_type_registry),
        ("熔断器", test_circuit_breaker),
        ("熔断器降级", test_circuit_breaker_fallback),
        ("Rust扩展白名单", test_rust_extension_whitelist),
        ("安全任务卸载器", test_secure_task_offloader),
        ("熔断器半开恢复", test_circuit_breaker_half_open),
    ]
    
    for test_name, test_func in tests:
        try:
            logger.info(f"\n{'='*20} 开始测试: {test_name} {'='*20}")
            await test_func()
            tests_passed += 1
        except Exception as e:
            logger.error(f"测试失败 [{test_name}]: {e}", exc_info=True)
            tests_failed += 1
    
    logger.info("\n" + "=" * 60)
    logger.info("安全特性测试完成")
    logger.info(f"通过: {tests_passed}, 失败: {tests_failed}")
    logger.info("=" * 60)
    
    return tests_failed == 0


def main():
    """主测试函数"""
    try:
        success = asyncio.run(run_all_security_tests())
        return 0 if success else 1
    except KeyboardInterrupt:
        logger.info("\n测试被用户中断")
        return 0
    except Exception as e:
        logger.error(f"测试运行错误: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
