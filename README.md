# Nexus Python SDK

## What is Nexus?

[Nexus](https://github.com/nexus-rpc/) is a synchronous RPC protocol. Arbitrary duration operations are modeled on top of
a set of pre-defined synchronous RPCs.

A Nexus caller calls a handler. The handler may respond inline (synchronous response) or
return a token referencing the ongoing operation (asynchronous response). The caller can
cancel an asynchronous operation, check for its outcome, or fetch its current state. The
caller can also specify a callback URL, which the handler uses to deliver the result of
an asynchronous operation when it is ready.

## Installation

```
uv add nexus-rpc
```
or
```
pip install nexus-rpc
```

## Usage

The SDK currently supports two use cases:

1. As an end user, defining Nexus services and operations.

2. Implementing a Nexus handler that can accept and respond to incoming Nexus requests, dispatching to the corresponding user-defined Nexus operation.

The handler in (2) would form part of a server or worker that processes Nexus requests; the SDK does not yet provide reference implementations of these, or of a Nexus client.

### Defining Nexus services and operations

```python
from dataclasses import dataclass

import nexusrpc


@dataclass
class MyInput:
    name: str


@dataclass
class MyOutput:
    message: str


@nexusrpc.service
class MyNexusService:
    my_sync_operation: nexusrpc.Operation[MyInput, MyOutput]


@nexusrpc.handler.service_handler(service=MyNexusService)
class MyNexusServiceHandler:
    # You can create an __init__ method accepting what is needed by your operation
    # handlers to handle requests. You will typically instantiate your service handler class
    # when starting your Nexus server/worker.

    # This is a Nexus operation that responds synchronously to all requests. That means
    # that the `start` method returns the final operation result.
    #
    # Sync operations are free to make arbitrary network calls.
    @nexusrpc.handler.sync_operation
    async def my_sync_operation(
        self, ctx: nexusrpc.handler.StartOperationContext, input: MyInput
    ) -> MyOutput:
        return MyOutput(message=f"Hello {input.name}!")
```

### Implementing and registering a dynamic Operation handler

A dynamic Operation handler handles requests whose operation name is not registered with a service handler. Named Operations take precedence. A service handler can have one dynamic handler, with or without named Operations.

The handler receives the requested operation name through `ctx.operation` and raw input as
`nexusrpc.LazyValue`. Decode the input with `await input.consume(as_type=...)`. Do not use the input after the handler returns. The handler can be sync or async.

```python
from typing import Any

import nexusrpc.handler


class MyDynamicOperation(nexusrpc.handler.OperationHandler[nexusrpc.LazyValue, Any]):
    # Dynamic handler that simply echoes the input back synchronously.
    async def start(
        self, ctx: nexusrpc.handler.StartOperationContext, input: nexusrpc.LazyValue
    ) -> nexusrpc.handler.StartOperationResultSync[Any]:
        value = await input.consume(as_type=str)
        return nexusrpc.handler.StartOperationResultSync(value)

    async def cancel(
        self, ctx: nexusrpc.handler.CancelOperationContext, token: str
    ) -> None:
        raise NotImplementedError("An operation that responded synchronously cannot be cancelled.")
```

Register the handler with `@nexusrpc.handler.operation_handler(dynamic=True)` on your Nexus service handler. Each service can have maximum 1 dynamic handler. The registration will error if:

* A name is provided for the dynamic handler
* A dynamic handler is already defined on this service handler

```python
@nexusrpc.handler.service_handler(name="example-service")
class MyDynamicServiceHandler:
    @nexusrpc.handler.operation_handler(dynamic=True)
    def forward(self) -> nexusrpc.handler.OperationHandler[nexusrpc.LazyValue, Any]:
        return MyDynamicOperation()


handler = nexusrpc.handler.Handler([MyDynamicServiceHandler()])
```

Middleware applies to dynamic handlers as it does to named Operations and receives the undecoded `nexusrpc.LazyValue` on start.

### Implementing and registering a dynamic Service handler

> This API is experimental and may change.

A dynamic Service handler handles requests whose service name has no registered service handler. Decorate the class with `@nexusrpc.handler.service_handler(dynamic=True)`. It cannot specify `name` or `service`. Define named Operations and an optional dynamic Operation handler on it, as on any other service handler. Handlers get the requested service name through `ctx.service`.

```python
@nexusrpc.handler.service_handler(dynamic=True)
class MyDynamicService:
    @nexusrpc.handler.sync_operation
    async def describe(self, ctx: nexusrpc.handler.StartOperationContext, input: None) -> str:
        return ctx.service

    @nexusrpc.handler.operation_handler(dynamic=True)
    def forward(self) -> nexusrpc.handler.OperationHandler[nexusrpc.LazyValue, Any]:
        return MyDynamicOperation()


handler = nexusrpc.handler.Handler([MyNexusServiceHandler(), MyDynamicService()])
```

Routing rules:

* A named service takes precedence. Only unknown service names reach the dynamic service.
* An unknown operation in a named service uses that service's dynamic Operation handler, or returns `NOT_FOUND`. It does not reach the dynamic service.
* In the dynamic service, named Operations take precedence over its dynamic Operation handler. With neither, the request returns `NOT_FOUND`.

A `Handler` accepts at most one dynamic service handler. A `Handler` with only a dynamic service handler is valid. Middleware applies to the dynamic service as it does to named services.

---

_Versions 1.0.1 and earlier of the `nexus-rpc` package on PyPI belong to an unrelated
project. The Nexus Python SDK starts at version 1.1.0._
