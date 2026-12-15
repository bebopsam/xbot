"""xbot: a self-hosted X (Twitter) reply bot packaged as a Hermes platform plugin.

adapter.py is the X platform adapter (kind: platform): the operator mention is the
trigger, the gateway runs one restricted Hermes agent turn, and the adapter sends
one public reply. xbot_tools.py holds the client tools. Both are imported lazily so
plugin discovery stays cheap.
"""


import importlib.util
import logging
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))


def _load_client_tools():
    """Load this plugin's xbot_tools.py without colliding with Hermes' core `tools`."""
    path = os.path.join(_HERE, "xbot_tools.py")
    spec = importlib.util.spec_from_file_location("xbot_client_tools", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def register(ctx):
    """Register the X platform adapter and its client tools.

    The gateway invokes the package register with a full plugin context; the
    tools-only discovery path has no register_platform. Guard both paths so a
    tools context never crashes the platform registration.
    """
    if _HERE not in sys.path:
        sys.path.insert(0, _HERE)
    if hasattr(ctx, "register_platform"):
        import xbot_settings

        settings = xbot_settings.capture_ctx_settings(ctx)
        profile_home = xbot_settings.capture_profile_home(ctx)
        approval_runtime = None
        try:
            import xbot_approval_gateway

            approval_runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
                profile_home=profile_home, settings=settings
            )
            approval_runtime.register_handlers(ctx)
        except Exception as exc:  # noqa: BLE001 - approval runtime is optional/fail-closed
            logging.getLogger("plugins.platforms.xbot").warning(
                "xbot approval runtime unavailable: %s", exc
            )
            approval_runtime = None
        from adapter import register as register_platform

        register_platform(
            ctx,
            approval_runtime=approval_runtime,
            profile_home=profile_home,
            settings=settings,
        )
    _load_client_tools().register_tools(ctx)
