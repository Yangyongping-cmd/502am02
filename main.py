"""
自适应量子化微服务编排系统 - 主入口
"""
import asyncio
import sys
from typing import Optional

from utils.logger import get_logger
from utils.config import load_config

from core.async_core import get_orchestrator, AsyncServiceOrchestrator
from digital_twin.container_sim import get_digital_twin_orchestrator, DigitalTwinOrchestrator
from traffic_sim.traffic_generator import get_traffic_generator, TrafficGenerator
from ml_deadlock.deadlock_predictor import get_deadlock_predictor, DeadlockPredictor
from self_healing.hot_updater import get_healing_orchestrator, SelfHealingOrchestrator
from offloading.task_offloader import get_task_offloader, TaskOffloader, ExecutionBackend


logger = get_logger("Main")


class AdaptiveQuantizationOrchestrator:
    """自适应量子化微服务编排器 - 主系统类"""
    
    def __init__(self):
        self.config = load_config()
        self.logger = get_logger("AdaptiveQuantizationOrchestrator")
        
        self.async_orchestrator = get_orchestrator()
        self.digital_twin_orchestrator = get_digital_twin_orchestrator()
        self.traffic_generator = get_traffic_generator()
        self.deadlock_predictor = get_deadlock_predictor()
        self.healing_orchestrator = get_healing_orchestrator()
        self.task_offloader = get_task_offloader()
        
        self._is_running = False
        self._shutdown_event = asyncio.Event()
        
        self.logger.info("Adaptive Quantization Orchestrator initialized")
    
    async def start(self):
        """启动系统"""
        self.logger.info("Starting Adaptive Quantization Orchestrator...")
        
        self._is_running = True
        
        await self.healing_orchestrator.start_health_monitoring(
            check_interval_seconds=self.config.self_healing.monitoring_interval_seconds
        )
        
        self.logger.info("System started successfully")
    
    async def stop(self):
        """停止系统"""
        self.logger.info("Stopping Adaptive Quantization Orchestrator...")
        
        self._is_running = False
        self._shutdown_event.set()
        
        self.healing_orchestrator.stop_health_monitoring()
        self.deadlock_predictor.stop_monitoring()
        
        await self.async_orchestrator.graceful_shutdown()
        
        self.logger.info("System stopped successfully")
    
    async def run_digital_twin_simulation(self,
                                            service_handler,
                                            simulation_duration_seconds: float = 30.0,
                                            concurrent_users: int = 1000) -> dict:
        """运行数字孪生模拟"""
        self.logger.info(
            f"Starting digital twin simulation: duration={simulation_duration_seconds}s, "
            f"concurrent_users={concurrent_users}"
        )
        
        container_id = self.digital_twin_orchestrator.create_container(
            name="simulated_service",
            handler=service_handler
        )
        
        async def simulation_handler(request):
            return await self.digital_twin_orchestrator.run_container(container_id)
        
        traffic_metrics = await self.traffic_generator.generate_constant_traffic(
            handler=simulation_handler,
            target_service="simulated_service",
            duration_seconds=simulation_duration_seconds,
            requests_per_second=concurrent_users // 10
        )
        
        prediction = await self.deadlock_predictor.predict(
            self.digital_twin_orchestrator,
            traffic_metrics
        )
        
        simulation_metrics = self.digital_twin_orchestrator.get_simulation_metrics()
        
        result = {
            'traffic_metrics': {
                'total_requests': traffic_metrics.total_requests,
                'successful_requests': traffic_metrics.successful_requests,
                'failed_requests': traffic_metrics.failed_requests,
                'avg_response_time_ms': traffic_metrics.avg_response_time_ms,
                'p95_response_time_ms': traffic_metrics.p95_response_time_ms,
                'requests_per_second': traffic_metrics.requests_per_second
            },
            'deadlock_prediction': {
                'risk_level': prediction.risk_level.value,
                'probability': prediction.deadlock_probability,
                'confidence': prediction.confidence,
                'recommendations': prediction.recommended_actions
            },
            'simulation_metrics': simulation_metrics,
            'container_id': container_id
        }
        
        self.logger.info(
            f"Digital twin simulation completed: deadlock_risk={prediction.risk_level.value}, "
            f"probability={prediction.deadlock_probability:.2f}"
        )
        
        return result
    
    async def offload_compute_task(self,
                                    function,
                                    *args,
                                    force_backend: Optional[str] = None,
                                    **kwargs):
        """卸载计算任务"""
        backend = None
        if force_backend:
            backend_map = {
                'python': ExecutionBackend.PYTHON,
                'wasm': ExecutionBackend.WASM,
                'rust': ExecutionBackend.RUST
            }
            backend = backend_map.get(force_backend.lower())
        
        result = await self.task_offloader.offload(
            function,
            *args,
            force_backend=backend,
            **kwargs
        )
        
        return result
    
    def get_system_status(self) -> dict:
        """获取系统状态"""
        async_metrics = self.async_orchestrator.get_system_metrics()
        health_status = self.healing_orchestrator.get_health_status()
        offloading_stats = self.task_offloader.get_offloading_stats()
        
        return {
            'system_running': self._is_running,
            'async_orchestrator': async_metrics,
            'health_monitoring': health_status,
            'offloading': offloading_stats,
            'config': {
                'log_level': self.config.log_level,
                'enable_profiling': self.config.enable_profiling
            }
        }


async def demo_run():
    """演示运行"""
    logger.info("=== 自适应量子化微服务编排系统 - 演示 ===")
    
    orchestrator = AdaptiveQuantizationOrchestrator()
    
    await orchestrator.start()
    
    async def sample_service(twin_orchestrator, container_id, *args, **kwargs):
        """示例服务 - 模拟资源竞争"""
        import random
        import time
        
        resource_a = "database_connection"
        resource_b = "file_lock"
        
        acquired_a = await twin_orchestrator.acquire_container_lock(container_id, resource_a)
        if acquired_a:
            await asyncio.sleep(random.uniform(0.001, 0.01))
            
            acquired_b = await twin_orchestrator.acquire_container_lock(container_id, resource_b)
            if acquired_b:
                await asyncio.sleep(random.uniform(0.001, 0.005))
                twin_orchestrator.release_container_lock(container_id, resource_b)
            
            twin_orchestrator.release_container_lock(container_id, resource_a)
        
        return {"status": "success", "container_id": container_id}
    
    logger.info("\n1. 运行数字孪生模拟...")
    simulation_result = await orchestrator.run_digital_twin_simulation(
        service_handler=sample_service,
        simulation_duration_seconds=5.0,
        concurrent_users=100
    )
    
    logger.info(f"   流量指标: 总请求={simulation_result['traffic_metrics']['total_requests']}, "
                f"成功率={simulation_result['traffic_metrics']['successful_requests']}")
    logger.info(f"   死锁预测: 风险等级={simulation_result['deadlock_prediction']['risk_level']}, "
                f"概率={simulation_result['deadlock_prediction']['probability']:.2f}")
    
    logger.info("\n2. 演示任务卸载...")
    
    def compute_intensive_task(data_size: int = 10000):
        """计算密集型任务"""
        import random
        import math
        
        total = 0.0
        for i in range(data_size):
            total += math.sin(random.random()) * math.cos(random.random())
        return total
    
    result = await orchestrator.offload_compute_task(
        compute_intensive_task,
        data_size=5000
    )
    logger.info(f"   计算任务结果: {result:.4f}")
    
    logger.info("\n3. 系统状态...")
    status = orchestrator.get_system_status()
    logger.info(f"   系统运行中: {status['system_running']}")
    logger.info(f"   健康监控活跃: {status['health_monitoring']['monitoring_active']}")
    
    await orchestrator.stop()
    
    logger.info("\n=== 演示完成 ===")
    
    return simulation_result


def main():
    """主函数"""
    logger.info("自适应量子化微服务编排系统")
    logger.info("=" * 50)
    
    try:
        result = asyncio.run(demo_run())
        return 0
    except KeyboardInterrupt:
        logger.info("\n用户中断，正在关闭系统...")
        return 0
    except Exception as e:
        logger.error(f"系统错误: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
