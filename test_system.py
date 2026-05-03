"""
系统测试模块
"""
import asyncio
import sys

from utils.logger import get_logger
from core.async_core import get_orchestrator
from digital_twin.container_sim import get_digital_twin_orchestrator
from traffic_sim.traffic_generator import get_traffic_generator
from ml_deadlock.deadlock_predictor import get_deadlock_predictor
from self_healing.hot_updater import get_healing_orchestrator
from offloading.task_offloader import get_task_offloader


logger = get_logger("TestSystem")


async def test_async_core():
    """测试异步IO核心"""
    logger.info("=== 测试异步IO核心 ===")
    
    orchestrator = get_orchestrator()
    
    async def sample_async_task(x, y):
        await asyncio.sleep(0.01)
        return x + y
    
    def sample_sync_task(x, y):
        return x * y
    
    service_id_1 = orchestrator.register_service("async_add", sample_async_task)
    service_id_2 = orchestrator.register_service("sync_mul", sample_sync_task)
    
    result1 = await orchestrator.submit_task(service_id_1, 5, 3)
    logger.info(f"异步任务结果: 5 + 3 = {result1}")
    assert result1 == 8, f"期望8，得到{result1}"
    
    result2 = await orchestrator.submit_task(service_id_2, 5, 3)
    logger.info(f"同步任务结果: 5 * 3 = {result2}")
    assert result2 == 15, f"期望15，得到{result2}"
    
    metrics = orchestrator.get_system_metrics()
    logger.info(f"系统指标: {metrics}")
    
    logger.info("异步IO核心测试通过 ✓")


async def test_digital_twin():
    """测试数字孪生机制"""
    logger.info("=== 测试数字孪生机制 ===")
    
    twin_orchestrator = get_digital_twin_orchestrator()
    
    async def container_handler(twin_orch, container_id, *args, **kwargs):
        resource_name = "test_resource"
        
        acquired = await twin_orch.acquire_container_lock(container_id, resource_name)
        if acquired:
            await asyncio.sleep(0.001)
            twin_orch.release_container_lock(container_id, resource_name)
        
        return {"container_id": container_id, "success": acquired}
    
    container_id = twin_orchestrator.create_container(
        name="test_container",
        handler=container_handler
    )
    logger.info(f"创建容器: {container_id}")
    
    result = await twin_orchestrator.run_container(container_id)
    logger.info(f"容器执行结果: {result}")
    
    deadlocks = twin_orchestrator.detect_deadlocks()
    logger.info(f"检测到的死锁: {deadlocks}")
    
    metrics = twin_orchestrator.get_simulation_metrics()
    logger.info(f"模拟指标: {metrics}")
    
    logger.info("数字孪生机制测试通过 ✓")


async def test_traffic_generator():
    """测试流量生成器"""
    logger.info("=== 测试流量生成器 ===")
    
    traffic_gen = get_traffic_generator()
    
    request_count = 0
    async def sample_handler(request):
        nonlocal request_count
        request_count += 1
        await asyncio.sleep(0.001)
        return {"status": "ok", "request_id": request.request_id}
    
    logger.info("生成恒定流量 (持续2秒)...")
    metrics = await traffic_gen.generate_constant_traffic(
        handler=sample_handler,
        target_service="test_service",
        duration_seconds=2.0,
        requests_per_second=50
    )
    
    logger.info(f"流量指标:")
    logger.info(f"  总请求数: {metrics.total_requests}")
    logger.info(f"  成功请求: {metrics.successful_requests}")
    logger.info(f"  失败请求: {metrics.failed_requests}")
    logger.info(f"  平均响应时间: {metrics.avg_response_time_ms:.2f}ms")
    logger.info(f"  请求速率: {metrics.requests_per_second:.2f} req/s")
    
    logger.info("流量生成器测试通过 ✓")


async def test_deadlock_predictor():
    """测试死锁预测器"""
    logger.info("=== 测试死锁预测器 ===")
    
    predictor = get_deadlock_predictor()
    twin_orchestrator = get_digital_twin_orchestrator()
    
    async def risky_handler(twin_orch, container_id, *args, **kwargs):
        resource_a = "resource_A"
        resource_b = "resource_B"
        
        if container_id.endswith("1"):
            await twin_orch.acquire_container_lock(container_id, resource_a)
            await asyncio.sleep(0.01)
            await twin_orch.acquire_container_lock(container_id, resource_b)
        else:
            await twin_orch.acquire_container_lock(container_id, resource_b)
            await asyncio.sleep(0.01)
            await twin_orch.acquire_container_lock(container_id, resource_a)
        
        return {"status": "done"}
    
    container1 = twin_orchestrator.create_container("container_1", risky_handler)
    container2 = twin_orchestrator.create_container("container_2", risky_handler)
    
    prediction = await predictor.predict(twin_orchestrator)
    
    logger.info(f"死锁预测结果:")
    logger.info(f"  风险等级: {prediction.risk_level.value}")
    logger.info(f"  死锁概率: {prediction.deadlock_probability:.2f}")
    logger.info(f"  置信度: {prediction.confidence:.2f}")
    logger.info(f"  推荐操作: {prediction.recommended_actions}")
    
    history = predictor.get_prediction_history(limit=5)
    logger.info(f"预测历史记录数: {len(history)}")
    
    logger.info("死锁预测器测试通过 ✓")


async def test_self_healing():
    """测试自愈性热更新"""
    logger.info("=== 测试自愈性热更新 ===")
    
    healing_orchestrator = get_healing_orchestrator()
    
    def flaky_function(x, y):
        """一个不稳定的函数"""
        if x < 0:
            raise ValueError("x不能为负数")
        return x + y
    
    try:
        flaky_function(-1, 2)
    except ValueError as e:
        event = healing_orchestrator.capture_exception(e)
        logger.info(f"捕获异常事件: {event.exception_type} - {event.exception_message}")
    
    health_status = healing_orchestrator.get_health_status()
    logger.info(f"健康状态:")
    logger.info(f"  监控活跃: {health_status['monitoring_active']}")
    logger.info(f"  总异常数: {health_status['exceptions']['total']}")
    logger.info(f"  总补丁数: {health_status['patches']['total']}")
    logger.info(f"  可用策略: {health_status['healing_strategies_available']}")
    
    logger.info("自愈性热更新测试通过 ✓")


async def test_task_offloading():
    """测试任务卸载机制"""
    logger.info("=== 测试任务卸载机制 ===")
    
    offloader = get_task_offloader()
    
    def simple_task(n):
        """简单任务"""
        return sum(range(n))
    
    def compute_intensive_task(size):
        """计算密集型任务"""
        import math
        result = 0.0
        for i in range(size):
            result += math.sin(i) * math.cos(i)
        return result
    
    logger.info("测试简单任务卸载...")
    result1 = await offloader.offload(simple_task, 1000)
    logger.info(f"简单任务结果: {result1}")
    assert result1 == sum(range(1000)), f"结果不匹配"
    
    logger.info("测试计算密集型任务卸载...")
    result2 = await offloader.offload(compute_intensive_task, 1000)
    logger.info(f"计算密集型任务结果: {result2:.4f}")
    
    stats = offloader.get_offloading_stats()
    logger.info(f"卸载统计:")
    logger.info(f"  总任务数: {stats['total_tasks']}")
    logger.info(f"  后端分布: {stats['backend_distribution']}")
    logger.info(f"  运行中任务: {stats['running_tasks']}")
    
    logger.info("任务卸载机制测试通过 ✓")


async def run_all_tests():
    """运行所有测试"""
    logger.info("=" * 60)
    logger.info("自适应量子化微服务编排系统 - 测试套件")
    logger.info("=" * 60)
    
    test_passed = 0
    test_failed = 0
    
    tests = [
        ("异步IO核心", test_async_core),
        ("数字孪生机制", test_digital_twin),
        ("流量生成器", test_traffic_generator),
        ("死锁预测器", test_deadlock_predictor),
        ("自愈性热更新", test_self_healing),
        ("任务卸载机制", test_task_offloading),
    ]
    
    for test_name, test_func in tests:
        try:
            logger.info(f"\n{'='*20} 开始测试: {test_name} {'='*20}")
            await test_func()
            test_passed += 1
        except Exception as e:
            logger.error(f"测试失败 [{test_name}]: {e}", exc_info=True)
            test_failed += 1
    
    logger.info("\n" + "=" * 60)
    logger.info("测试完成")
    logger.info(f"通过: {test_passed}, 失败: {test_failed}")
    logger.info("=" * 60)
    
    return test_failed == 0


def main():
    """主测试函数"""
    try:
        success = asyncio.run(run_all_tests())
        return 0 if success else 1
    except KeyboardInterrupt:
        logger.info("\n测试被用户中断")
        return 0
    except Exception as e:
        logger.error(f"测试运行错误: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
