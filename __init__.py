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
        import xbot_reply_length
        import xbot_settings

        settings = xbot_settings.capture_ctx_settings(ctx)
        profile_home = xbot_settings.capture_profile_home(ctx)
        logger = logging.getLogger("plugins.platforms.xbot")
        tool_controller = None
        try:
            import xbot_tool_approval

            tool_controller = xbot_tool_approval.ToolApprovalController(
                profile_home=profile_home, settings=settings
            )
        except Exception as exc:  # noqa: BLE001 - tool hooks fail closed if unavailable
            logger.error("xbot platform disabled: tool approval controller unavailable: %s", exc)
        hooks_ok = tool_controller is not None
        register_hook = getattr(ctx, "register_hook", None)
        if hooks_ok and not callable(register_hook):
            hooks_ok = False
            logger.error(
                "xbot platform disabled: ctx.register_hook unavailable; "
                "X tool approval hooks would fail open"
            )
        def _reply_length_hook(profile_home_value):
            def transform_llm_output(
                response_text, session_id="", model="", platform="", **kwargs
            ):
                kwargs.setdefault("profile_home", profile_home_value)
                return xbot_reply_length.transform_llm_output(
                    response_text,
                    session_id=session_id,
                    model=model,
                    platform=platform,
                    **kwargs,
                )

            return transform_llm_output

        def pre_gateway_dispatch(
            event=None, gateway=None, session_store=None, **kwargs
        ):
            try:
                import xbot_approval_gateway

                return xbot_approval_gateway.pre_gateway_dispatch(
                    event,
                    settings=settings,
                    profile_home=profile_home,
                    gateway=gateway,
                    session_store=session_store,
                    **kwargs,
                )
            except Exception as exc:  # noqa: BLE001 - hook must fail open
                logger.debug(
                    "xbot pre_gateway_dispatch hook failed open: %s",
                    type(exc).__name__,
                )
                return None

        if hooks_ok:
            for hook_name, callback in (
                ("pre_tool_call", tool_controller.pre_tool_call),
                ("post_tool_call", tool_controller.post_tool_call),
                ("transform_tool_result", tool_controller.transform_tool_result),
                ("post_approval_response", tool_controller.post_approval_response),
                ("transform_llm_output", _reply_length_hook(profile_home)),
                ("pre_gateway_dispatch", pre_gateway_dispatch),
            ):
                try:
                    register_hook(hook_name, callback)
                except Exception as exc:  # noqa: BLE001 - fail closed downstream
                    hooks_ok = False
                    logger.error(
                        "xbot platform disabled: tool approval hook %s registration failed: %s",
                        hook_name,
                        exc,
                    )
        if hooks_ok:
            approval_runtime = None
            try:
                import xbot_approval_gateway

                approval_runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
                    profile_home=profile_home,
                    settings=settings,
                    tool_controller=tool_controller,
                )
                approval_runtime.register_handlers(ctx)
            except Exception as exc:  # noqa: BLE001 - approval runtime is optional/fail-closed
                logger.warning("xbot approval runtime unavailable: %s", exc)
                approval_runtime = None
            from adapter import register as register_platform

            register_platform(
                ctx,
                approval_runtime=approval_runtime,
                profile_home=profile_home,
                settings=settings,
                tool_controller=tool_controller,
            )
    _load_client_tools().register_tools(ctx)
