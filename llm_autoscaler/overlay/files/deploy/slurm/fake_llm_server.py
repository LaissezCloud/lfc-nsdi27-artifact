#!/usr/bin/env python3
"""Minimal OpenAI-compatible tool server for an isolated Slurm smoke test."""

import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
            return
        self.send_error(404)

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length", "0"))
        request = json.loads(self.rfile.read(length))
        messages = request.get("messages", [])
        tool_names = {t.get("function", {}).get("name") for t in request.get("tools", [])}
        if "hold" in tool_names or tool_names == {"submit_market_plan"}:
            self._reply(continuous_agent_call(messages, tool_names))
            return
        prompt = " ".join(str(message.get("content", "")) for message in messages)
        match = re.search(r"snapshot sequence (\d+)", prompt)
        sequence = int(match.group(1)) if match else 0
        profile_match = re.search(r"profile (batch|infer|train)", prompt)
        profile = profile_match.group(1) if profile_match else "unknown"

        if messages and messages[-1].get("role") == "tool":
            arguments = json.dumps(
                {
                    "decision_id": f"smoke-{profile}-{sequence}",
                    "snapshot_sequence": sequence,
                    "desired_bids": [],
                    "sell_node_ids": [],
                    "rationale": "isolated smoke hold",
                    "diagnostics": {"smoke": 1},
                },
                separators=(",", ":"),
            )
            call = {
                "id": "final",
                "type": "function",
                "function": {"name": "submit_market_plan", "arguments": arguments},
            }
        else:
            call = {
                "id": "read-budget",
                "type": "function",
                "function": {"name": "get_budget", "arguments": "{}"},
            }

        self._reply(call)

    def _reply(self, call):
        response = {
            "choices": [{"message": {"role": "assistant", "tool_calls": [call]}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5},
        }
        body = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format, *_args):
        return


def _json_after(text, marker):
    start = text.find(marker)
    if start < 0:
        return {}
    line = text[start + len(marker):].lstrip("\n").split("\n", 1)[0]
    try:
        return json.loads(line)
    except ValueError:
        return {}


def continuous_agent_call(messages, tool_names):
    """Deterministic stand-in for the telemetry-driven agent protocol.

    Bids for the cheapest-ask node type until the node floor (or one node) is
    covered, then holds; when a plan is required it re-submits current bids.
    """
    user_text = "\n".join(str(m.get("content", "")) for m in messages if m.get("role") == "user")
    config = _json_after(user_text, "CONFIG (static for this workload):")
    window = _json_after(user_text, "CURRENT WINDOW:")
    limits = config.get("limits", {})
    held = len(window.get("holdings", []))
    open_bids = window.get("open_bids", [])
    max_nodes = int(limits.get("max_nodes", 0)) or 1 << 30
    kept, room = [], max_nodes - held
    for b in open_bids:  # never keep more open bids than the node limit allows
        take = min(int(b.get("count", 1)), max(room, 0))
        if take > 0:
            kept.append({**b, "count": take})
            room -= take
    open_bids = kept
    open_count = sum(int(b.get("count", 1)) for b in open_bids)
    want = min(max(1, int(limits.get("min_nodes", 0))), max_nodes) - held - open_count
    desired = [
        {"selector": {"type": b["node_type"], "topology": {"locality": b.get("locality") or "Anywhere"}},
         "count": int(b.get("count", 1)), "unit_price": b["price"], "currency": config.get("currency", "credits")}
        for b in open_bids
    ]
    quotes = sorted((q for q in window.get("market", []) if q.get("best_ask", 0) > 0), key=lambda q: q["best_ask"])
    if want > 0 and quotes:
        price = round(quotes[0]["best_ask"] * 1.05, 3)
        if limits.get("max_bid", 0) > 0:
            price = min(price, limits["max_bid"])
        price = max(price, limits.get("min_bid", 0.01))
        desired.append({"selector": {"type": quotes[0]["node_type"], "topology": {"locality": "Anywhere"}},
                        "count": want, "unit_price": price, "currency": config.get("currency", "credits")})
    if (want <= 0 or not quotes) and "hold" in tool_names:
        arguments = {"reason": "fake agent: target covered"}
        name = "hold"
    else:
        name = "submit_market_plan"
        arguments = {
            "decision_id": "fake", "snapshot_sequence": int(window.get("snapshot_sequence", 0)),
            "desired_bids": desired, "sell_node_ids": [],
            "rationale": "fake agent: cover node floor at cheapest ask", "diagnostics": {"want": want},
        }
    return {"id": "fake", "type": "function", "function": {"name": name, "arguments": json.dumps(arguments, separators=(",", ":"))}}


if __name__ == "__main__":
    host = os.environ.get("FAKE_LLM_HOST", "127.0.0.1")
    port = int(os.environ.get("FAKE_LLM_PORT", "19080"))
    ThreadingHTTPServer((host, port), Handler).serve_forever()
