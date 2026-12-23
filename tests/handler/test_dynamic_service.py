from dataclasses import dataclass, field
from typing import Any, Optional

import pytest

import nexusrpc
from nexusrpc import Content
from nexusrpc.handler import (
    CancelOperationContext,
    Handler,
    MiddlewareSafeOperationHandler,
    OperationContext,
    OperationHandler,
    OperationHandlerMiddleware,
    StartOperationContext,
    StartOperationResultSync,
    operation_handler,
    service_handler,
    sync_operation,
)
from nexusrpc.handler._core import ServiceHandler
from tests.helpers import TestOperationTaskCancellation


@dataclass
class RecordingSerializer:
    """Returns a fixed value and records the type each consume asked for."""

    value: Any
    as_types: list[Optional[type[Any]]] = field(default_factory=list)

    async def serialize(self, value: Any) -> Content:  # pyright: ignore[reportUnusedParameter]
        raise NotImplementedError

    async def deserialize(
        self,
        content: Content,  # pyright: ignore[reportUnusedParameter]
        as_type: Optional[type[Any]] = None,
    ) -> Any:
        self.as_types.append(as_type)
        return self.value


def start_context(service: str, operation: str) -> StartOperationContext:
    return StartOperationContext(
        service=service,
        operation=operation,
        headers={},
        request_id="req",
        task_cancellation=TestOperationTaskCancellation(),
    )


def cancel_context(service: str, operation: str) -> CancelOperationContext:
    return CancelOperationContext(
        service=service,
        operation=operation,
        headers={},
        task_cancellation=TestOperationTaskCancellation(),
    )


class Recorder(OperationHandler[Any, Any]):
    """Records the service, operation, and input of each request it receives."""

    def __init__(self, label: str, calls: list[tuple[str, str, str, Any]]) -> None:
        self.label = label
        self.calls = calls

    async def start(self, ctx: StartOperationContext, input: Any) -> Any:
        self.calls.append((self.label, ctx.service, ctx.operation, input))
        return StartOperationResultSync(self.label)

    async def cancel(self, ctx: CancelOperationContext, token: str) -> None:
        self.calls.append((self.label, ctx.service, ctx.operation, token))


def make_handler(
    *,
    named_has_dynamic_op: bool,
    register_dynamic_service: bool,
    dynamic_has_dynamic_op: bool,
) -> tuple[Handler, list[tuple[str, str, str, Any]]]:
    calls: list[tuple[str, str, str, Any]] = []

    @service_handler(name="tools")
    class Tools:
        @operation_handler
        def describe(self) -> OperationHandler[int, str]:
            return Recorder("tools.describe", calls)

    @service_handler(name="tools")
    class ToolsWithFallback(Tools):
        @operation_handler(dynamic=True)
        def forward(self) -> OperationHandler[nexusrpc.LazyValue, Any]:
            return Recorder("tools.dynamic", calls)

    @service_handler(dynamic=True)
    class Services:
        @operation_handler
        def describe(self) -> OperationHandler[int, str]:
            return Recorder("dynamic.describe", calls)

    @service_handler(dynamic=True)
    class ServicesWithFallback(Services):
        @operation_handler(dynamic=True)
        def forward(self) -> OperationHandler[nexusrpc.LazyValue, Any]:
            return Recorder("dynamic.dynamic", calls)

    handlers: list[Any] = [ToolsWithFallback() if named_has_dynamic_op else Tools()]
    if register_dynamic_service:
        handlers.append(
            ServicesWithFallback() if dynamic_has_dynamic_op else Services()
        )
    return Handler(handlers), calls


# A named service takes precedence, only unknown service names reach the dynamic service,
# and operation selection inside the dynamic service works as in a named service.
@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["start", "cancel"])
@pytest.mark.parametrize(
    [
        "service",
        "operation",
        "named_has_dynamic_op",
        "register_dynamic_service",
        "dynamic_has_dynamic_op",
        "expected",
    ],
    [
        pytest.param("tools", "describe", False, True, True, "tools.describe", id="named-service-named-op"),
        pytest.param("tools", "create", True, True, True, "tools.dynamic", id="named-service-dynamic-op"),
        pytest.param("tools", "create", False, True, True, None, id="named-service-unknown-op"),
        pytest.param("orders", "describe", False, True, True, "dynamic.describe", id="dynamic-service-named-op"),
        pytest.param("orders", "create", False, True, True, "dynamic.dynamic", id="dynamic-service-dynamic-op"),
        pytest.param("orders", "create", False, True, False, None, id="dynamic-service-unknown-op"),
        pytest.param("orders", "describe", False, False, False, None, id="no-dynamic-service"),
    ],
)  # fmt: skip
async def test_dynamic_service_routing(
    method: str,
    service: str,
    operation: str,
    named_has_dynamic_op: bool,
    register_dynamic_service: bool,
    dynamic_has_dynamic_op: bool,
    expected: Optional[str],
):
    handler, calls = make_handler(
        named_has_dynamic_op=named_has_dynamic_op,
        register_dynamic_service=register_dynamic_service,
        dynamic_has_dynamic_op=dynamic_has_dynamic_op,
    )

    async def call() -> None:
        if method == "start":
            _ = await handler.start_operation(
                start_context(service, operation),
                nexusrpc.LazyValue(RecordingSerializer(5), {}),
            )
        else:
            await handler.cancel_operation(cancel_context(service, operation), "token")

    if expected is None:
        with pytest.raises(nexusrpc.HandlerError) as err:
            await call()
        assert err.value.type == nexusrpc.HandlerErrorType.NOT_FOUND
    else:
        await call()
    assert [c[:3] for c in calls] == (
        [(expected, service, operation)] if expected else []
    )


# Named operations in the dynamic service decode typed input. The dynamic operation gets
# the undecoded LazyValue.
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ["operation", "expected_types"],
    [("describe", [int]), ("create", [])],
)
async def test_dynamic_service_input_decoding(
    operation: str, expected_types: list[type[Any]]
):
    handler, calls = make_handler(
        named_has_dynamic_op=False,
        register_dynamic_service=True,
        dynamic_has_dynamic_op=True,
    )
    serializer = RecordingSerializer(5)
    _ = await handler.start_operation(
        start_context("orders", operation), nexusrpc.LazyValue(serializer, {})
    )
    assert serializer.as_types == expected_types
    if expected_types:
        assert calls[0][3] == 5
    else:
        assert isinstance(calls[0][3], nexusrpc.LazyValue)


@service_handler(dynamic=True)
class DynamicOnly:
    @sync_operation
    async def describe(self, ctx: StartOperationContext, _input: None) -> str:
        return ctx.service


def test_dynamic_service_is_not_a_named_service():
    handler = Handler([DynamicOnly()])
    assert handler.service_handlers == {}


# Callers get a service name from the definition. A dynamic service has no name to give.
def test_dynamic_service_has_no_public_definition():
    assert nexusrpc.get_service_definition(DynamicOnly) is None
    with pytest.raises(ValueError, match="not a valid Nexus service definition"):
        _ = service_handler(service=DynamicOnly)


# Inherited methods get their own operation, so the parent service keeps its name.
def test_operation_in_dynamic_service_has_no_service():
    @service_handler(name="tools")
    class Tools:
        @sync_operation
        async def describe(self, ctx: StartOperationContext, _input: None) -> str:
            return ctx.service

    @service_handler(dynamic=True)
    class DynamicTools(Tools):
        pass

    dynamic_op = nexusrpc.get_operation(DynamicTools.describe)
    named_op = nexusrpc.get_operation(Tools.describe)
    assert dynamic_op and dynamic_op.service is None
    assert named_op and named_op.service and named_op.service.name == "tools"


def test_is_dynamic_service_handler():
    @service_handler
    class Named:
        @operation_handler(dynamic=True)
        def forward(self) -> OperationHandler[nexusrpc.LazyValue, Any]:
            raise NotImplementedError

    class Undecorated(DynamicOnly):
        pass

    assert nexusrpc.is_dynamic_service_handler(DynamicOnly)
    # A dynamic operation does not make its service dynamic.
    assert not nexusrpc.is_dynamic_service_handler(Named)
    assert not nexusrpc.is_dynamic_service_handler(Undecorated)
    assert not nexusrpc.is_dynamic_service_handler("orders")


# ServiceHandler instances can be registered directly.
@pytest.mark.asyncio
async def test_prebuilt_dynamic_service_handler():
    handler = Handler([ServiceHandler.from_user_instance(DynamicOnly())])
    assert handler.service_handlers == {}
    result = await handler.start_operation(
        start_context("orders", "describe"),
        nexusrpc.LazyValue(RecordingSerializer(None), {}),
    )
    assert isinstance(result, StartOperationResultSync)
    assert result.value == "orders"


# The class does not become a service handler by inheritance, as with a named service.
def test_undecorated_subclass_is_rejected():
    class Undecorated(DynamicOnly):
        pass

    with pytest.raises(RuntimeError, match="does not have a service definition"):
        _ = Handler([Undecorated()])


@pytest.mark.asyncio
async def test_not_found_does_not_expose_the_handler_class():
    handler = Handler([DynamicOnly()])
    with pytest.raises(nexusrpc.HandlerError) as err:
        await handler.cancel_operation(cancel_context("orders", "create"), "token")
    assert err.value.type == nexusrpc.HandlerErrorType.NOT_FOUND
    assert "DynamicOnly" not in str(err.value)


def test_second_dynamic_service_is_rejected():
    with pytest.raises(RuntimeError, match="already been registered"):
        _ = Handler([DynamicOnly(), DynamicOnly()])


@pytest.mark.parametrize(
    "kwargs", [{"name": "tools"}, {"name": ""}, {"service": object}]
)
def test_dynamic_service_rejects_name_and_service(kwargs: dict[str, Any]):
    with pytest.raises(ValueError, match="cannot specify service or name"):
        _ = service_handler(dynamic=True, **kwargs)


def test_blocking_operation_in_dynamic_service_requires_an_executor():
    @service_handler(dynamic=True)
    class Blocking:
        @sync_operation
        def describe(self, ctx: StartOperationContext, _input: None) -> str:
            return ctx.service

    with pytest.raises(RuntimeError, match="not an `async def` method"):
        _ = Handler([Blocking()])


class RecordingMiddleware(OperationHandlerMiddleware):
    def __init__(self) -> None:
        self.services: list[str] = []

    def intercept(
        self, ctx: OperationContext, next: MiddlewareSafeOperationHandler
    ) -> MiddlewareSafeOperationHandler:
        self.services.append(ctx.service)
        return next


@pytest.mark.asyncio
async def test_middleware_runs_for_dynamic_service():
    middleware = RecordingMiddleware()
    handler = Handler([DynamicOnly()], middleware=[middleware])
    result = await handler.start_operation(
        start_context("orders", "describe"),
        nexusrpc.LazyValue(RecordingSerializer(None), {}),
    )
    assert isinstance(result, StartOperationResultSync)
    assert result.value == "orders"
    assert middleware.services == ["orders"]
