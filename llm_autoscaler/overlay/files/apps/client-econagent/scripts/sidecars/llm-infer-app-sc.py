"""Sidecar hooks for this LLM-autoscaled app; see _llm_agent_sidecar.py."""

import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location("_llm_agent_sidecar", Path(__file__).with_name("_llm_agent_sidecar.py"))
_shared = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_shared)

build = _shared.build
up = _shared.up
down = _shared.down
