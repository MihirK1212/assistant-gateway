"""
Celery worker bootstrap. Importing this module sets up this process's ClauqBTM
and exports `celery_app` for `celery -A`.
"""

from __future__ import annotations

import asyncio
import os
import sys

from assistant_gateway.chat_orchestrator.orchestration.orchestrator import (
    ConversationOrchestrator,
)
from assistant_gateway.runner.config import parse_config

GATEWAY_WORKING_DIR_ENV_VAR = "GATEWAY_WORKING_DIR"
cwd = os.environ.get(GATEWAY_WORKING_DIR_ENV_VAR)
if cwd is None:
    raise RuntimeError(
        f"Environment variable '{GATEWAY_WORKING_DIR_ENV_VAR}' is not set. "
        "This variable should contain the working directory of your gateway project."
    )
if cwd not in sys.path:
    sys.path.insert(0, cwd)

CONFIG_PATH_ENV_VAR = "GATEWAY_CONFIG_PATH"
config_path = os.environ.get(CONFIG_PATH_ENV_VAR)
if config_path is None:
    raise RuntimeError(
        f"Environment variable '{CONFIG_PATH_ENV_VAR}' is not set. "
        "This variable should contain the path to your JSON gateway config file."
    )

parsed_config = parse_config(config_path)
gateway_config = parsed_config.gateway_config

if gateway_config.clauq_btm is None:
    raise RuntimeError(
        "GatewayConfig.clauq_btm is not configured. Background task processing requires a ClauqBTM instance."
    )

# registers "orchestrator.run_agent" and Celery task "clauq.execute_task".
orchestrator = ConversationOrchestrator(config=gateway_config)

"""
- setup() gets run on the  gateway_config.clauq_btm instance innside ConversationOrchestrator
- since gateway_config is passed by reference, the celery_app variable below uses the same instance as the one in ConversationOrchestrator
"""

"""
- the celery app variable here is used to start the celery workers
- but the webservices (eg:- fastapi app) use a different celery app created inside a different clauq_btm instance
- the webservice clauq_btm -> celery communicates with the celery workers via the redis broker, and the workers execute the registered executor function
"""
celery_app = gateway_config.clauq_btm.celery_app
