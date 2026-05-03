"""
流量模拟和并发测试模块
"""
import asyncio
import json
import random
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

from utils.config import load_config, TrafficSimulationConfig
from utils.logger import get_logger


class RequestType(Enum):
    """请求类型枚举"""
    HTTP_GET = "http_get"
    HTTP_POST = "http_post"
    HTTP_PUT = "http_put"
    HTTP_DELETE = "http_delete"
    RPC_CALL = "rpc_call"
    MESSAGE_QUEUE = "message_queue"


class TrafficPattern(Enum):
    """流量模式枚举"""
    CONSTANT = "constant"
    BURST = "burst"
    RAMP_UP = "ramp_up"
    RAMP_DOWN = "ramp_down"
    RANDOM = "random"
    SINUSOIDAL = "sinusoidal"


@dataclass
class SimulatedRequest:
    """模拟请求"""
    request_id: str
    request_type: RequestType
    payload_size: int
    target_service: str
    priority: int = 0
    headers: Dict[str, str] = field(default_factory=dict)
    payload: Optional[bytes] = None
    created_time: float = field(default_factory=time.time)
    sent_time: Optional[float] = None
    received_time: Optional[float] = None
    response_time_ms: float = 0.0
    success: bool = False
    error_message: Optional[str] = None


@dataclass
class TrafficMetrics:
    """流量指标"""
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    avg_response_time_ms: float = 0.0
    min_response_time_ms: float = 0.0
    max_response_time_ms: float = 0.0
    p95_response_time_ms: float = 0.0
    p99_response_time_ms: float = 0.0
    requests_per_second: float = 0.0
    total_bytes_sent: int = 0
    total_bytes_received: int = 0
    start_time: Optional[float] = None
    end_time: Optional[float] = None


class PayloadGenerator:
    """负载生成器"""
    
    def __init__(self, config: TrafficSimulationConfig):
        self.config = config
        self.logger = get_logger("PayloadGenerator")
    
    def generate_payload(self, size: Optional[int] = None) -> bytes:
        """生成指定大小的负载"""
        if size is None:
            size = random.choice(self.config.variable_payload_sizes)
        
        payload = b''
        remaining = size
        
        while remaining > 0:
            chunk_size = min(remaining, 1024)
            chunk = bytes([random.randint(0, 255) for _ in range(chunk_size)])
            payload += chunk
            remaining -= chunk_size
        
        return payload
    
    def generate_json_payload(self, data: Optional[Dict] = None) -> bytes:
        """生成JSON格式的负载"""
        if data is None:
            data = {
                'request_id': str(uuid4()),
                'timestamp': time.time(),
                'data': {
                    'value': random.random(),
                    'items': [random.randint(1, 100) for _ in range(random.randint(1, 10))]
                }
            }
        
        return json.dumps(data).encode('utf-8')


class NetworkSimulator:
    """网络模拟器"""
    
    def __init__(self, config: TrafficSimulationConfig):
        self.config = config
        self.logger = get_logger("NetworkSimulator")
        self._delay_enabled = True
    
    async def simulate_network_latency(self) -> float:
        """模拟网络延迟"""
        if not self._delay_enabled:
            return 0.0
        
        min_latency = self.config.simulated_network_latency_min_ms
        max_latency = self.config.simulated_network_latency_max_ms
        
        latency_ms = random.uniform(min_latency, max_latency)
        
        latency_seconds = latency_ms / 1000.0
        await asyncio.sleep(latency_seconds)
        
        return latency_ms
    
    def simulate_packet_loss(self, loss_rate: float = 0.01) -> bool:
        """模拟丢包"""
        return random.random() < loss_rate
    
    def simulate_jitter(self, base_latency_ms: float, jitter_factor: float = 0.2) -> float:
        """模拟抖动"""
        jitter_amount = base_latency_ms * jitter_factor
        return base_latency_ms + random.uniform(-jitter_amount, jitter_amount)


class TrafficGenerator:
    """流量生成器"""
    
    def __init__(self):
        self.config = load_config()
        self.traffic_config = self.config.traffic_simulation
        self.logger = get_logger("TrafficGenerator")
        
        self.payload_generator = PayloadGenerator(self.traffic_config)
        self.network_simulator = NetworkSimulator(self.traffic_config)
        
        self.requests: List[SimulatedRequest] = []
        self.metrics = TrafficMetrics()
        self._is_running = False
        self._stop_event = asyncio.Event()
    
    def create_request(self, 
                       request_type: RequestType,
                       target_service: str,
                       payload_size: Optional[int] = None,
                       priority: int = 0,
                       headers: Optional[Dict[str, str]] = None) -> SimulatedRequest:
        """创建模拟请求"""
        request_id = str(uuid4())
        
        if payload_size is None:
            payload_size = random.choice(self.traffic_config.variable_payload_sizes)
        
        payload = self.payload_generator.generate_payload(payload_size)
        
        request = SimulatedRequest(
            request_id=request_id,
            request_type=request_type,
            payload_size=payload_size,
            target_service=target_service,
            priority=priority,
            headers=headers or {},
            payload=payload
        )
        
        self.requests.append(request)
        
        return request
    
    async def send_request(self, 
                          request: SimulatedRequest,
                          handler: Callable[[SimulatedRequest], Any]) -> Any:
        """发送请求"""
        request.sent_time = time.time()
        
        try:
            latency_ms = await self.network_simulator.simulate_network_latency()
            self.logger.debug(f"Network latency simulated: {latency_ms}ms")
            
            if asyncio.iscoroutinefunction(handler):
                response = await handler(request)
            else:
                response = await asyncio.to_thread(handler, request)
            
            request.received_time = time.time()
            request.response_time_ms = (request.received_time - request.sent_time) * 1000
            request.success = True
            
            return response
            
        except Exception as e:
            request.success = False
            request.error_message = str(e)
            self.logger.error(f"Request failed: {request.request_id}", error=str(e))
            raise
    
    async def generate_constant_traffic(self,
                                        handler: Callable,
                                        target_service: str,
                                        duration_seconds: float,
                                        requests_per_second: int = 100) -> TrafficMetrics:
        """生成恒定流量"""
        self._is_running = True
        self.metrics = TrafficMetrics()
        self.metrics.start_time = time.time()
        
        interval = 1.0 / requests_per_second
        total_requests = int(duration_seconds * requests_per_second)
        
        self.logger.info(f"Starting constant traffic generation: {requests_per_second} req/s, "
                        f"duration: {duration_seconds}s, total: {total_requests} requests")
        
        async def send_single_request():
            nonlocal requests_sent
            request = self.create_request(
                request_type=random.choice(list(RequestType)),
                target_service=target_service
            )
            
            try:
                await self.send_request(request, handler)
                self.metrics.successful_requests += 1
            except Exception:
                self.metrics.failed_requests += 1
            
            self.metrics.total_requests += 1
        
        tasks = []
        start_time = time.time()
        requests_sent = 0
        
        while time.time() - start_time < duration_seconds and not self._stop_event.is_set():
            if requests_sent < total_requests:
                task = asyncio.create_task(send_single_request())
                tasks.append(task)
                requests_sent += 1
            
            await asyncio.sleep(interval)
        
        await asyncio.gather(*tasks, return_exceptions=True)
        
        self._calculate_metrics()
        self.metrics.end_time = time.time()
        self._is_running = False
        
        return self.metrics
    
    async def generate_burst_traffic(self,
                                     handler: Callable,
                                     target_service: str,
                                     burst_size: int = 1000,
                                     burst_count: int = 5,
                                     burst_interval_seconds: float = 5.0) -> TrafficMetrics:
        """生成突发流量"""
        self._is_running = True
        self.metrics = TrafficMetrics()
        self.metrics.start_time = time.time()
        
        self.logger.info(f"Starting burst traffic generation: {burst_count} bursts of {burst_size} requests, "
                        f"interval: {burst_interval_seconds}s")
        
        for burst_num in range(burst_count):
            if self._stop_event.is_set():
                break
            
            self.logger.info(f"Burst {burst_num + 1}/{burst_count}")
            
            tasks = []
            for _ in range(burst_size):
                request = self.create_request(
                    request_type=random.choice(list(RequestType)),
                    target_service=target_service
                )
                
                task = asyncio.create_task(self._send_and_track(request, handler))
                tasks.append(task)
            
            await asyncio.gather(*tasks, return_exceptions=True)
            
            if burst_num < burst_count - 1:
                await asyncio.sleep(burst_interval_seconds)
        
        self._calculate_metrics()
        self.metrics.end_time = time.time()
        self._is_running = False
        
        return self.metrics
    
    async def _send_and_track(self, request: SimulatedRequest, handler: Callable):
        """发送请求并跟踪指标"""
        try:
            await self.send_request(request, handler)
            self.metrics.successful_requests += 1
        except Exception:
            self.metrics.failed_requests += 1
        
        self.metrics.total_requests += 1
    
    def _calculate_metrics(self):
        """计算流量指标"""
        if not self.requests:
            return
        
        response_times = [
            req.response_time_ms 
            for req in self.requests 
            if req.success and req.response_time_ms > 0
        ]
        
        if response_times:
            self.metrics.avg_response_time_ms = sum(response_times) / len(response_times)
            self.metrics.min_response_time_ms = min(response_times)
            self.metrics.max_response_time_ms = max(response_times)
            
            sorted_times = sorted(response_times)
            p95_index = int(len(sorted_times) * 0.95)
            p99_index = int(len(sorted_times) * 0.99)
            
            self.metrics.p95_response_time_ms = sorted_times[p95_index] if p95_index < len(sorted_times) else sorted_times[-1]
            self.metrics.p99_response_time_ms = sorted_times[p99_index] if p99_index < len(sorted_times) else sorted_times[-1]
        
        if self.metrics.start_time and self.metrics.end_time:
            duration = self.metrics.end_time - self.metrics.start_time
            if duration > 0:
                self.metrics.requests_per_second = self.metrics.total_requests / duration
        
        self.metrics.total_bytes_sent = sum(req.payload_size for req in self.requests)
        self.metrics.total_bytes_received = self.metrics.total_bytes_sent
    
    def stop(self):
        """停止流量生成"""
        self._stop_event.set()
        self._is_running = False
    
    def get_current_metrics(self) -> TrafficMetrics:
        """获取当前指标"""
        return self.metrics


_traffic_generator: Optional[TrafficGenerator] = None


def get_traffic_generator() -> TrafficGenerator:
    """获取流量生成器实例"""
    global _traffic_generator
    if _traffic_generator is None:
        _traffic_generator = TrafficGenerator()
    return _traffic_generator
