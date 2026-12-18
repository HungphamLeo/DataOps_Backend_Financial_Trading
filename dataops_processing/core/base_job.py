"""
core/base_job.py — Abstract Base Class cho tất cả các Job trong dataops_processing.

Áp dụng Strategy Pattern & Template Method:
    - Mỗi chỉ báo (Indicator) hoặc bài toán xử lý dữ liệu (VWAP, Volume Bars, Funding Anomaly...)
      là một Concrete Strategy kế thừa từ BaseProcessingJob.
    - Nhận config và paths qua Dependency Injection từ ProcessingOrchestrator.
"""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Dict, Optional

from dataops_processing.log.logger_setup import logger_manager

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from dataops_processing.config.paths import StoragePathResolver
    from dataops_processing.config.settings import ProcessingSettings

logger = logger_manager.get_logger(__name__)

class BaseProcessingJob(ABC):
    """
    Abstract base class định nghĩa contract cho mọi job xử lý dữ liệu (batch & streaming).
    """

    def __init__(
        self,
        settings: "ProcessingSettings",
        paths: "StoragePathResolver",
    ) -> None:
        self.settings = settings
        self.paths = paths

    @property
    @abstractmethod
    def name(self) -> str:
        """Tên định danh duy nhất của job (dùng trong CLI dispatch và registry)."""
        pass

    @property
    @abstractmethod
    def job_type(self) -> str:
        """Loại job: 'streaming' hoặc 'batch'."""
        pass

    @property
    def description(self) -> str:
        """Mô tả vắn tắt mục đích của job."""
        return self.__doc__ or "Processing job"

    def validate_params(self, **kwargs: Any) -> None:
        """
        Hook kiểm tra tính hợp lệ của tham số trước khi thực thi.
        Các subclass có thể override để custom validation.
        """
        pass

    @abstractmethod
    def execute(self, spark: Optional["SparkSession"] = None, **kwargs: Any) -> Any:
        """
        Thực thi logic tính toán chính của job.

        Args:
            spark: SparkSession tùy chọn (nếu None, job sẽ tự khởi tạo qua build_spark_session).
            **kwargs: Tham số bổ sung truyền vào từ CLI / orchestrator.

        Returns:
            Kết quả tính toán (dict với batch job, hoặc streaming query/None với streaming job).
        """
        pass
    
    def route_to_dlq(self, topic: str, key: str, payload: Any, error: Exception) -> None:
        try:
            from kafka import KafkaProducer

            producer = KafkaProducer(
                bootstrap_servers=self.settings.kafka.bootstrap_servers,
                acks="all",
                retries=3,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8"),
            )

            msg = {
                "source_topic": topic,
                "key": key,
                "payload": payload if isinstance(payload, (dict, list, str, int, float, bool)) else str(payload),
                "failure_reason": str(error),
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "job": self.name,
            }

            producer.send(f"{topic}.dlq", key=key, value=msg)
            producer.flush()
            producer.close()
            logger.warning("Routed poison message to DLQ topic=%s key=%s reason=%s", f"{topic}.dlq", key, error)
        except Exception as dlq_exc:
            logger.exception("CRITICAL: Failed to write message into DLQ: %s", dlq_exc)


    def run(self, spark: Optional["SparkSession"] = None, **kwargs: Any) -> Any:
        try:
            self.validate_params(**kwargs)
            logger.info("Executing job '%s' (type=%s)", self.name, self.job_type)
            return self.execute(spark=spark, **kwargs)
        except Exception as exc:
            dlq_topic = kwargs.get("dlq_topic")
            dlq_payload = kwargs.get("dlq_payload")
            if dlq_topic is not None and dlq_payload is not None:
                self.route_to_dlq(
                    dlq_topic,
                    kwargs.get("dlq_key", "unknown"),
                    dlq_payload,
                    exc,
                )
                logger.exception("Poison pill isolated by DLQ for job=%s topic=%s", self.name, dlq_topic)
            else:
                logger.exception("Job failed; no explicit DLQ payload/topic provided: job=%s", self.name)
            return None
