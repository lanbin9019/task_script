import grpc
import json
import logging

from ..exception_repo.call_chain import CallChainTracer, CallChainNode
from ..exception_repo.rollback_engine import RollbackEngine
from ..exception_repo.fault_analyzer import FaultPatternAnalyzer

logger = logging.getLogger(__name__)


class ExceptionRepositoryServicer:
    """gRPC servicer for Exception Repository - Python serves, Go calls."""

    def __init__(
        self,
        tracer: CallChainTracer,
        rollback_engine: RollbackEngine,
        fault_analyzer: FaultPatternAnalyzer,
    ):
        self.tracer = tracer
        self.rollback = rollback_engine
        self.analyzer = fault_analyzer

    async def ReportException(self, request, context):
        for entry in request.call_chain:
            node = CallChainNode(
                service_id=entry.service_id,
                operation=entry.operation,
                start_time_ns=entry.start_time_ns,
                end_time_ns=entry.end_time_ns,
                status=entry.status,
                dependencies=list(entry.dependencies),
            )
            self.tracer.record_event(request.transaction_id, node)

        analysis = self.analyzer.analyze(
            transaction_id=request.transaction_id,
            error_type=request.error_type,
            service_path=request.service_path,
        )

        rollback_id = ""
        if analysis.get("circuit_breaker_triggered"):
            plan = self.rollback.compute_rollback_plan(request.transaction_id)
            if plan:
                rollback_id = f"rb-{request.transaction_id}"

        return {"received": True, "rollback_id": rollback_id}

    async def GetRollbackPlan(self, request, context):
        plan = self.rollback.compute_rollback_plan(request.transaction_id)
        if plan is None:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"No call chain for txn {request.transaction_id}")
            return {"transaction_id": request.transaction_id, "steps": []}

        steps = []
        for step in plan.steps:
            steps.append({
                "order": step.order,
                "service_id": step.service_id,
                "compensating_action": step.compensating_action,
                "payload": step.payload,
            })

        return {"transaction_id": plan.transaction_id, "steps": steps}

    async def RecordCallChain(self, request, context):
        entry = request.entry
        node = CallChainNode(
            service_id=entry.service_id,
            operation=entry.operation,
            start_time_ns=entry.start_time_ns,
            end_time_ns=entry.end_time_ns,
            status=entry.status,
            dependencies=list(entry.dependencies),
        )
        self.tracer.record_event(request.transaction_id, node)
        return {"recorded": True}
