package merak.mcp;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/**
 * Pluggable MCP (Model Context Protocol) client transport abstraction (stdio, Streamable HTTP, or
 * in-memory test double).
 */
public interface McpToolTransport {
    record McpToolMetadata(String name, String description, Map<String, Object> inputSchemaJson) {}

    /** Lists currently advertised tools on the remote MCP server ({@code tools/list}). */
    CompletionStage<List<McpToolMetadata>> listTools();

    /** Invokes a tool on the remote MCP server ({@code tools/call}). */
    CompletionStage<Map<String, Object>> callTool(String toolName, Map<String, Object> arguments);
}
