from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional
import uuid

@dataclass
class ScheduleMeta:
    priority: int = 5                       # 0 (lowest) .. 10 (highest)
    deadline: Optional[float] = None        # epoch seconds, None = no deadline
    depends_on: List[str] = field(default_factory=list)
    budget_group: str = "default"
    request_id: str = ""
    # Optional opaque label used by benchmarks / reports
    label: str = ""

    def normalized(self) -> "ScheduleMeta":
        rid = self.request_id or f"req-{uuid.uuid4().hex[:12]}"
        return ScheduleMeta(
            priority=int(self.priority),
            deadline=self.deadline,
            depends_on=list(self.depends_on or []),
            budget_group=self.budget_group or "default",
            request_id=rid,
            label=self.label,
        )

def attach_schedule_meta(query, priority: int = 5, deadline: Optional[float] = None,
                         depends_on: Optional[List[str]] = None,
                         budget_group: str = "default",
                         request_id: str = "",
                         label: str = "") -> ScheduleMeta:
    meta = ScheduleMeta(
        priority=priority,
        deadline=deadline,
        depends_on=list(depends_on or []),
        budget_group=budget_group or "default",
        request_id=request_id,
        label=label,
    )
    object.__setattr__(query, "_schedule_meta", meta)
    return meta

def get_schedule_meta(obj) -> ScheduleMeta:
    meta = getattr(obj, "schedule_meta", None) or getattr(obj, "_schedule_meta", None)
    if isinstance(meta, ScheduleMeta):
        return meta.normalized()
    if isinstance(meta, dict):
        return ScheduleMeta(**meta).normalized()
    priority = getattr(obj, "priority", None)
    return ScheduleMeta(priority=priority if priority is not None else 5).normalized()
