"""
死锁预测机器学习模块
"""
import asyncio
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
from uuid import uuid4

from utils.config import load_config, MLDeadlockConfig
from utils.logger import get_logger

try:
    import numpy as np
    from sklearn.ensemble import RandomForestClassifier, IsolationForest
    from sklearn.preprocessing import StandardScaler
    SKLEARN_AVAILABLE = True
except ImportError:
    SKLEARN_AVAILABLE = False


class DeadlockRiskLevel(Enum):
    """死锁风险级别"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class DeadlockFeatures:
    """死锁预测特征"""
    feature_id: str = field(default_factory=lambda: str(uuid4()))
    timestamp: float = field(default_factory=time.time)
    
    total_containers: int = 0
    running_containers: int = 0
    waiting_containers: int = 0
    blocked_containers: int = 0
    
    total_locks: int = 0
    held_locks: int = 0
    waiting_locks: int = 0
    lock_acquisition_rate: float = 0.0
    lock_contention_rate: float = 0.0
    
    avg_wait_time_ms: float = 0.0
    max_wait_time_ms: float = 0.0
    
    wait_chain_length: int = 0
    potential_cycles: int = 0
    
    resource_utilization_ratio: float = 0.0
    queue_length_ratio: float = 0.0
    
    concurrent_operations: int = 0
    shared_resource_access_rate: float = 0.0
    
    is_deadlock: bool = False


@dataclass
class DeadlockPrediction:
    """死锁预测结果"""
    prediction_id: str = field(default_factory=lambda: str(uuid4()))
    timestamp: float = field(default_factory=time.time)
    
    risk_level: DeadlockRiskLevel = DeadlockRiskLevel.LOW
    deadlock_probability: float = 0.0
    
    involved_containers: List[str] = field(default_factory=list)
    involved_resources: List[str] = field(default_factory=list)
    
    wait_chain: List[Tuple[str, str, str]] = field(default_factory=list)
    
    confidence: float = 0.0
    model_type: str = "default"
    
    recommended_actions: List[str] = field(default_factory=list)


class BaseModel(ABC):
    """基础模型抽象类"""
    
    @abstractmethod
    def train(self, features: List[DeadlockFeatures], labels: List[bool]) -> None:
        """训练模型"""
        pass
    
    @abstractmethod
    def predict(self, features: DeadlockFeatures) -> Tuple[float, Dict[str, Any]]:
        """预测死锁概率"""
        pass
    
    @abstractmethod
    def online_learn(self, features: DeadlockFeatures, is_deadlock: bool) -> None:
        """在线学习"""
        pass


class RuleBasedModel(BaseModel):
    """基于规则的模型"""
    
    def __init__(self):
        self.logger = get_logger("RuleBasedModel")
        self.prediction_threshold = 0.7
    
    def train(self, features: List[DeadlockFeatures], labels: List[bool]) -> None:
        """规则模型不需要训练"""
        self.logger.info("Rule-based model training completed (no actual training needed)")
    
    def predict(self, features: DeadlockFeatures) -> Tuple[float, Dict[str, Any]]:
        """基于规则预测死锁"""
        score = 0.0
        reasons = []
        
        if features.potential_cycles > 0:
            score += 0.4
            reasons.append("Potential cycles detected")
        
        if features.wait_chain_length >= 3:
            score += 0.2
            reasons.append(f"Long wait chain: {features.wait_chain_length}")
        
        if features.lock_contention_rate > 0.5:
            score += 0.15
            reasons.append(f"High lock contention: {features.lock_contention_rate}")
        
        if features.waiting_containers > features.running_containers:
            score += 0.15
            reasons.append("More waiting than running containers")
        
        if features.max_wait_time_ms > 5000:
            score += 0.1
            reasons.append(f"Long max wait time: {features.max_wait_time_ms}ms")
        
        probability = min(score, 1.0)
        
        return probability, {"reasons": reasons}
    
    def online_learn(self, features: DeadlockFeatures, is_deadlock: bool) -> None:
        """规则模型在线学习"""
        self.logger.debug(f"Online learning: deadlock={is_deadlock}")


class EnsembleModel(BaseModel):
    """集成模型"""
    
    def __init__(self):
        self.logger = get_logger("EnsembleModel")
        self.scaler = StandardScaler()
        self.classifier = RandomForestClassifier(
            n_estimators=100,
            max_depth=10,
            random_state=42
        )
        self.anomaly_detector = IsolationForest(
            n_estimators=100,
            contamination=0.1,
            random_state=42
        )
        self.is_trained = False
        self.training_data: List[np.ndarray] = []
        self.training_labels: List[int] = []
    
    def _features_to_array(self, features: DeadlockFeatures) -> np.ndarray:
        """将特征转换为数组"""
        return np.array([
            features.total_containers,
            features.running_containers,
            features.waiting_containers,
            features.blocked_containers,
            features.total_locks,
            features.held_locks,
            features.waiting_locks,
            features.lock_acquisition_rate,
            features.lock_contention_rate,
            features.avg_wait_time_ms / 1000.0,
            features.max_wait_time_ms / 1000.0,
            features.wait_chain_length,
            features.potential_cycles,
            features.resource_utilization_ratio,
            features.queue_length_ratio,
            features.concurrent_operations,
            features.shared_resource_access_rate
        ]).reshape(1, -1)
    
    def train(self, features: List[DeadlockFeatures], labels: List[bool]) -> None:
        """训练模型"""
        if not SKLEARN_AVAILABLE:
            self.logger.warning("scikit-learn not available, using rule-based fallback")
            return
        
        if len(features) < 10:
            self.logger.warning(f"Insufficient training data: {len(features)} samples")
            return
        
        X = np.vstack([self._features_to_array(f) for f in features])
        y = np.array([1 if l else 0 for l in labels])
        
        self.scaler.fit(X)
        X_scaled = self.scaler.transform(X)
        
        self.classifier.fit(X_scaled, y)
        self.anomaly_detector.fit(X_scaled)
        
        self.training_data = list(X_scaled)
        self.training_labels = list(y)
        self.is_trained = True
        
        self.logger.info(f"Ensemble model trained with {len(features)} samples")
    
    def predict(self, features: DeadlockFeatures) -> Tuple[float, Dict[str, Any]]:
        """预测死锁"""
        if not SKLEARN_AVAILABLE or not self.is_trained:
            rule_model = RuleBasedModel()
            return rule_model.predict(features)
        
        X = self._features_to_array(features)
        X_scaled = self.scaler.transform(X)
        
        probabilities = self.classifier.predict_proba(X_scaled)
        deadlock_prob = probabilities[0][1] if len(probabilities[0]) > 1 else 0.0
        
        anomaly_score = self.anomaly_detector.score_samples(X_scaled)[0]
        anomaly_factor = max(0, min(1, 1 + anomaly_score / 10))
        
        combined_prob = deadlock_prob * 0.7 + anomaly_factor * 0.3
        
        feature_importance = dict(zip(
            ["total_containers", "running_containers", "waiting_containers", "blocked_containers",
             "total_locks", "held_locks", "waiting_locks", "lock_acquisition_rate",
             "lock_contention_rate", "avg_wait_time", "max_wait_time", "wait_chain_length",
             "potential_cycles", "resource_utilization", "queue_length", "concurrent_operations",
             "shared_resource_access"],
            self.classifier.feature_importances_
        ))
        
        return combined_prob, {
            "classifier_probability": deadlock_prob,
            "anomaly_factor": anomaly_factor,
            "feature_importance": feature_importance
        }
    
    def online_learn(self, features: DeadlockFeatures, is_deadlock: bool) -> None:
        """在线学习"""
        if not SKLEARN_AVAILABLE:
            return
        
        X = self._features_to_array(features)
        X_scaled = self.scaler.transform(X) if self.is_trained else X
        
        self.training_data.append(X_scaled[0])
        self.training_labels.append(1 if is_deadlock else 0)
        
        if len(self.training_data) >= 50:
            X = np.vstack(self.training_data)
            y = np.array(self.training_labels)
            
            if not self.is_trained:
                self.scaler.fit(X)
                X = self.scaler.transform(X)
            
            self.classifier.fit(X, y)
            self.anomaly_detector.fit(X)
            self.is_trained = True
            
            self.logger.info(f"Online learning completed with {len(self.training_data)} samples")
            
            self.training_data = self.training_data[-100:]
            self.training_labels = self.training_labels[-100:]


class FeatureExtractor:
    """特征提取器"""
    
    def __init__(self, config: MLDeadlockConfig):
        self.config = config
        self.logger = get_logger("FeatureExtractor")
        self.feature_history: List[DeadlockFeatures] = []
    
    def extract_from_simulation(self,
                                  digital_twin_orchestrator: Any,
                                  traffic_metrics: Optional[Any] = None) -> DeadlockFeatures:
        """从数字孪生模拟中提取特征"""
        metrics = digital_twin_orchestrator.get_simulation_metrics()
        containers = digital_twin_orchestrator.get_all_containers()
        resource_manager = digital_twin_orchestrator.resource_manager
        
        features = DeadlockFeatures()
        
        features.total_containers = metrics.get('total_containers', 0)
        features.running_containers = metrics.get('running_containers', 0)
        features.waiting_containers = metrics.get('waiting_containers', 0)
        features.blocked_containers = metrics.get('blocked_containers', 0)
        
        all_locks = resource_manager.get_all_locks()
        features.total_locks = len(all_locks)
        features.held_locks = sum(1 for lock in all_locks.values() if lock.is_held)
        features.waiting_locks = sum(len(lock.waiters) for lock in all_locks.values())
        
        total_acquisitions = sum(
            c.metrics.lock_acquisitions for c in containers if c.metrics
        )
        total_contentions = sum(
            c.metrics.lock_contentions for c in containers if c.metrics
        )
        
        if total_acquisitions > 0:
            features.lock_contention_rate = total_contentions / total_acquisitions
        
        wait_times = []
        for container in containers:
            if container.metrics and container.metrics.execution_time_ms > 0:
                wait_times.append(container.metrics.execution_time_ms)
        
        if wait_times:
            features.avg_wait_time_ms = sum(wait_times) / len(wait_times)
            features.max_wait_time_ms = max(wait_times)
        
        wait_graph = self._build_wait_graph(resource_manager)
        cycles = self._find_cycles(wait_graph)
        features.potential_cycles = len(cycles)
        
        if cycles:
            features.wait_chain_length = max(len(cycle) for cycle in cycles) if cycles else 0
        
        if traffic_metrics:
            features.concurrent_operations = traffic_metrics.total_requests
        
        self.feature_history.append(features)
        
        return features
    
    def _build_wait_graph(self, resource_manager: Any) -> Dict[str, List[str]]:
        """构建等待图"""
        from collections import defaultdict
        
        wait_graph = defaultdict(list)
        
        for lock_id, lock in resource_manager.get_all_locks().items():
            if lock.holder_container_id:
                for waiter in lock.waiters:
                    wait_graph[waiter].append(lock.holder_container_id)
        
        return dict(wait_graph)
    
    def _find_cycles(self, graph: Dict[str, List[str]]) -> List[List[str]]:
        """查找循环"""
        cycles = []
        visited = set()
        
        def has_cycle(node: str, path: List[str]):
            if node in path:
                cycle_start = path.index(node)
                cycle = path[cycle_start:]
                cycles.append(cycle)
                return
            
            if node in visited:
                return
            
            visited.add(node)
            new_path = path + [node]
            
            for neighbor in graph.get(node, []):
                has_cycle(neighbor, new_path)
        
        for node in graph:
            if node not in visited:
                has_cycle(node, [])
        
        return cycles
    
    def get_training_data(self) -> Tuple[List[DeadlockFeatures], List[bool]]:
        """获取训练数据"""
        labels = [f.is_deadlock for f in self.feature_history]
        return self.feature_history, labels


class DeadlockPredictor:
    """死锁预测器"""
    
    def __init__(self):
        self.config = load_config()
        self.ml_config = self.config.ml_deadlock
        self.logger = get_logger("DeadlockPredictor")
        
        self.feature_extractor = FeatureExtractor(self.ml_config)
        
        if self.ml_config.model_type == "ensemble" and SKLEARN_AVAILABLE:
            self.model = EnsembleModel()
            self.logger.info("Using ensemble model for deadlock prediction")
        else:
            self.model = RuleBasedModel()
            self.logger.info("Using rule-based model for deadlock prediction")
        
        self.prediction_history: List[DeadlockPrediction] = []
        self._is_monitoring = False
        self._monitoring_task: Optional[asyncio.Task] = None
    
    async def predict(self, 
                      digital_twin_orchestrator: Any,
                      traffic_metrics: Optional[Any] = None) -> DeadlockPrediction:
        """预测死锁"""
        features = self.feature_extractor.extract_from_simulation(
            digital_twin_orchestrator, traffic_metrics
        )
        
        probability, details = self.model.predict(features)
        
        risk_level = self._calculate_risk_level(probability)
        
        prediction = DeadlockPrediction(
            deadlock_probability=probability,
            risk_level=risk_level,
            model_type=self.ml_config.model_type,
            confidence=probability,
            recommended_actions=self._get_recommendations(risk_level, features, details)
        )
        
        self.prediction_history.append(prediction)
        
        self.logger.info(
            f"Deadlock prediction: risk={risk_level.value}, "
            f"probability={probability:.2f}",
            prediction_id=prediction.prediction_id
        )
        
        return prediction
    
    def _calculate_risk_level(self, probability: float) -> DeadlockRiskLevel:
        """计算风险级别"""
        threshold = self.ml_config.prediction_threshold
        
        if probability < 0.3:
            return DeadlockRiskLevel.LOW
        elif probability < threshold:
            return DeadlockRiskLevel.MEDIUM
        elif probability < 0.9:
            return DeadlockRiskLevel.HIGH
        else:
            return DeadlockRiskLevel.CRITICAL
    
    def _get_recommendations(self, 
                              risk_level: DeadlockRiskLevel,
                              features: DeadlockFeatures,
                              details: Dict) -> List[str]:
        """获取推荐操作"""
        recommendations = []
        
        if risk_level == DeadlockRiskLevel.LOW:
            recommendations.append("System operating normally")
        elif risk_level == DeadlockRiskLevel.MEDIUM:
            recommendations.append("Monitor lock contention closely")
            recommendations.append("Review long-running transactions")
        elif risk_level == DeadlockRiskLevel.HIGH:
            recommendations.append("Initiate preemptive resource reclamation")
            recommendations.append("Pause new task submission temporarily")
            recommendations.append("Review wait chains for potential issues")
        elif risk_level == DeadlockRiskLevel.CRITICAL:
            recommendations.append("IMMEDIATE: Initiate deadlock recovery procedures")
            recommendations.append("Kill suspected deadlocked containers")
            recommendations.append("Rollback in-flight transactions")
        
        reasons = details.get("reasons", [])
        if reasons:
            recommendations.extend([f"Issue: {r}" for r in reasons])
        
        return recommendations
    
    async def start_monitoring(self,
                                digital_twin_orchestrator: Any,
                                check_interval_seconds: float = 5.0):
        """开始监控"""
        self._is_monitoring = True
        self.logger.info(f"Starting deadlock monitoring (interval: {check_interval_seconds}s)")
        
        async def monitoring_loop():
            while self._is_monitoring:
                try:
                    prediction = await self.predict(digital_twin_orchestrator)
                    
                    if prediction.risk_level in [DeadlockRiskLevel.HIGH, DeadlockRiskLevel.CRITICAL]:
                        self.logger.warning(
                            f"High deadlock risk detected: {prediction.risk_level.value}",
                            probability=prediction.deadlock_probability,
                            recommendations=prediction.recommended_actions
                        )
                    
                    await asyncio.sleep(check_interval_seconds)
                    
                except Exception as e:
                    self.logger.error(f"Monitoring error: {e}")
                    await asyncio.sleep(1.0)
        
        self._monitoring_task = asyncio.create_task(monitoring_loop())
    
    def stop_monitoring(self):
        """停止监控"""
        self._is_monitoring = False
        if self._monitoring_task:
            self._monitoring_task.cancel()
        self.logger.info("Deadlock monitoring stopped")
    
    def train_model(self, features: List[DeadlockFeatures], labels: List[bool]):
        """训练模型"""
        self.model.train(features, labels)
        self.logger.info(f"Model trained with {len(features)} samples")
    
    def online_learn(self, features: DeadlockFeatures, is_deadlock: bool):
        """在线学习"""
        if self.ml_config.enable_online_learning:
            self.model.online_learn(features, is_deadlock)
    
    def get_prediction_history(self, limit: int = 100) -> List[DeadlockPrediction]:
        """获取预测历史"""
        return self.prediction_history[-limit:]


_predictor: Optional[DeadlockPredictor] = None


def get_deadlock_predictor() -> DeadlockPredictor:
    """获取死锁预测器实例"""
    global _predictor
    if _predictor is None:
        _predictor = DeadlockPredictor()
    return _predictor
