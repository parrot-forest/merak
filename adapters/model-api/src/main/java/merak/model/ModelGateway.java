package merak.model;

import merak.agent.*;
import merak.external.ExternalClient;

/** One model turn, without a framework-owned agent loop, tool execution, memory or retry policy. */
@FunctionalInterface
public interface ModelGateway extends ExternalClient<ModelRequest, ModelResponse> { }
