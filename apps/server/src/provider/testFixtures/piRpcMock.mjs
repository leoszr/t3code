#!/usr/bin/env node

import * as NodeFS from "node:fs";
import * as NodeReadline from "node:readline";

const args = process.argv.slice(2);
if (args.includes("--version")) {
  const delayMs = Number.parseInt(process.env.PI_MOCK_VERSION_DELAY_MS ?? "0", 10);
  if (delayMs > 0) {
    await new Promise((resolve) => setTimeout(resolve, delayMs));
  }
  process.stdout.write("0.84.1\n");
  process.exit(0);
}

const sessionIndex = args.indexOf("--session");
const sessionFile = sessionIndex >= 0 ? args[sessionIndex + 1] : "/tmp/pi-rpc-mock-session.jsonl";
let model = { provider: "mock", id: "model-1", name: "Mock Model" };
let waiting = false;

const emit = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const respond = (command, data) =>
  emit({
    id: command.id,
    type: "response",
    command: command.type,
    success: true,
    ...(data === undefined ? {} : { data }),
  });

process.on("SIGTERM", () => {
  if (process.env.PI_MOCK_SHUTDOWN_FILE) {
    NodeFS.writeFileSync(process.env.PI_MOCK_SHUTDOWN_FILE, "stopped", "utf8");
  }
  process.exit(0);
});

const rl = NodeReadline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  const command = JSON.parse(line);
  switch (command.type) {
    case "get_state":
      respond(command, {
        model,
        thinkingLevel: "medium",
        isStreaming: waiting,
        isCompacting: false,
        sessionFile,
        sessionId: "pi-mock-session-id",
      });
      return;
    case "get_available_models":
      respond(command, { models: [model] });
      return;
    case "set_model":
      model = { provider: command.provider, id: command.modelId, name: command.modelId };
      respond(command, model);
      return;
    case "prompt":
      respond(command);
      waiting = true;
      emit({ type: "agent_start" });
      if (command.message === "wait") return;
      if (command.message === "crash") {
        process.exit(3);
      }
      if (command.message === "tool") {
        emit({
          type: "tool_execution_start",
          toolCallId: "tool-1",
          toolName: "bash",
          args: { command: "printf onetwo" },
        });
        emit({
          type: "tool_execution_update",
          toolCallId: "tool-1",
          toolName: "bash",
          partialResult: { content: [{ type: "text", text: "one" }] },
        });
        emit({
          type: "tool_execution_update",
          toolCallId: "tool-1",
          toolName: "bash",
          partialResult: { content: [{ type: "text", text: "onetwo" }] },
        });
        emit({
          type: "tool_execution_end",
          toolCallId: "tool-1",
          toolName: "bash",
          result: { content: [{ type: "text", text: "onetwo" }] },
          isError: false,
        });
        waiting = false;
        emit({ type: "agent_settled" });
        return;
      }
      emit({ type: "message_start", message: { role: "assistant" } });
      const assistantText = command.message.includes("exactly one key: title")
        ? '{"title":"Pi generated title"}'
        : "hello from pi";
      emit({
        type: "message_update",
        assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: assistantText },
      });
      emit({
        type: "message_end",
        message: { role: "assistant", stopReason: "stop", content: [] },
      });
      waiting = false;
      emit({ type: "agent_settled" });
      return;
    case "abort":
      respond(command);
      emit({
        type: "message_end",
        message: { role: "assistant", stopReason: "aborted", content: [] },
      });
      waiting = false;
      emit({ type: "agent_settled" });
      return;
    case "get_tree":
      respond(command, { tree: [], leafId: null });
      return;
    case "fork":
      respond(command, { text: "forked", cancelled: false });
      return;
    case "extension_ui_response":
      return;
    default:
      emit({
        id: command.id,
        type: "response",
        command: command.type,
        success: false,
        error: `unsupported mock command: ${command.type}`,
      });
  }
});
