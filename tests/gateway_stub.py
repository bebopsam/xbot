"""Minimal offline stand-ins for the Hermes gateway package.

The adapter tests exercise real adapter code; CI does not install Hermes, so
without a stub those tests skip completely. ``ensure_gateway_stub()`` installs
the small surface adapter.py imports only when the real gateway package cannot
be imported, keeping the real gateway authoritative on a developer host.
"""
import dataclasses
import sys
import types


def _real_gateway_available() -> bool:
    try:
        import gateway.config  # noqa: F401
        import gateway.platform_registry  # noqa: F401
        import gateway.platforms.base  # noqa: F401
        import gateway.platforms.event  # noqa: F401

        return True
    except Exception:
        return False


def ensure_gateway_stub() -> bool:
    """Install stub modules when Hermes is absent; return True if stubbed."""
    if _real_gateway_available():
        return False

    gateway = sys.modules.get("gateway") or types.ModuleType("gateway")
    gateway.__path__ = []
    config = types.ModuleType("gateway.config")

    class Platform(str):
        @property
        def value(self):
            return str(self)

    class PlatformConfig:
        def __init__(self, *args, **kwargs):
            self.extra = kwargs.pop("extra", None)
            for key, value in kwargs.items():
                setattr(self, key, value)

    config.Platform = Platform
    config.PlatformConfig = PlatformConfig

    platforms = types.ModuleType("gateway.platforms")
    platforms.__path__ = []
    base = types.ModuleType("gateway.platforms.base")

    class BasePlatformAdapter:
        def __init__(self, config=None, platform=None):
            self.config = config
            self.platform = platform
            self._connected = False

        def _mark_connected(self):
            self._connected = True

        def _mark_disconnected(self):
            self._connected = False

        async def on_processing_complete(self, event, outcome):
            return None

    class SendResult:
        def __init__(self, success=False, message_id="", error=""):
            self.success = success
            self.message_id = message_id
            self.error = error

    base.BasePlatformAdapter = BasePlatformAdapter
    base.SendResult = SendResult

    event = types.ModuleType("gateway.platforms.event")

    class MessageType:
        TEXT = "text"

    class SessionSource:
        def __init__(self, **kwargs):
            self.role_authorized = bool(kwargs.pop("role_authorized", False))
            self.__dict__.update(kwargs)

    class MessageEvent:
        def __init__(self, **kwargs):
            self.text = kwargs.pop("text", "")
            self.message_type = kwargs.pop("message_type", MessageType.TEXT)
            self.user_id = kwargs.pop("user_id", "")
            self.user_name = kwargs.pop("user_name", "")
            self.source = kwargs.pop("source", None)
            self.message_id = kwargs.pop("message_id", "")
            self.reply_to_message_id = kwargs.pop("reply_to_message_id", None)
            self.reply_to_text = kwargs.pop("reply_to_text", None)
            self.reply_to_author_name = kwargs.pop("reply_to_author_name", None)
            self.channel_context = kwargs.pop("channel_context", None)
            self.media_urls = kwargs.pop("media_urls", None)
            self.media_types = kwargs.pop("media_types", None)
            self.allow_gateway_control = kwargs.pop("allow_gateway_control", True)
            self.metadata = kwargs.pop("metadata", {})
            self.__dict__.update(kwargs)

        def is_command(self):
            return str(self.text or "").lstrip().startswith("/")

    event.MessageType = MessageType
    event.SessionSource = SessionSource
    event.MessageEvent = MessageEvent

    registry = types.ModuleType("gateway.platform_registry")

    @dataclasses.dataclass
    class PlatformEntry:
        name: str = ""
        label: str = ""
        adapter_factory: object = None
        check_fn: object = None
        validate_config: object = None
        env_enablement_fn: object = None
        required_env: list = dataclasses.field(default_factory=list)
        allowed_users_env: str = ""
        max_message_length: int = 0
        platform_hint: str = ""
        emoji: str = ""
        trusted_inbound: bool = True
        supports_home_channel: bool = True
        first_contact_onboarding: bool = True
        display_tier: str = "full"
        display_overrides: dict = dataclasses.field(default_factory=dict)
        pii_safe: bool = False
        allowlist_suppresses_pairing: bool = False

    class PlatformRegistry:
        def __init__(self):
            self._entries = {}

        def is_registered(self, name):
            return str(name) in self._entries

        def register(self, entry):
            self._entries[str(getattr(entry, "name", ""))] = entry

    registry.PlatformEntry = PlatformEntry
    registry.platform_registry = PlatformRegistry()

    gateway.config = config
    gateway.platforms = platforms
    gateway.platform_registry = registry
    platforms.base = base
    platforms.event = event
    sys.modules.update(
        {
            "gateway": gateway,
            "gateway.config": config,
            "gateway.platforms": platforms,
            "gateway.platforms.base": base,
            "gateway.platforms.event": event,
            "gateway.platform_registry": registry,
        }
    )
    return True
