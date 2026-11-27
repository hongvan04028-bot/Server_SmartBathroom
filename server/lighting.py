"""Settings for the independent WS2812B device; light remains the CCT relay."""
import re

DEFAULT = {"color": "#B8E4D8", "brightness": 25}
EFFECTS = {"solid", "fade_in", "breathe", "rainbow", "cycle", "music_sync"}
COLOR_MODES = {"rainbow", "cycle"}


def settings(value):
    if not isinstance(value, dict) or set(value) not in ({"color", "brightness"}, {"color", "brightness", "effect", "duration_ms"}):
        raise ValueError("INVALID_LIGHTING")
    color, brightness = value["color"], value["brightness"]
    if (not isinstance(color, str) or not re.fullmatch(r"#[0-9a-fA-F]{6}", color)
            or type(brightness) is not int or not 0 <= brightness <= 100):
        raise ValueError("INVALID_LIGHTING")
    result = {"color": color.upper(), "brightness": brightness}
    if "effect" in value:
        effect, duration = value["effect"], value["duration_ms"]
        valid_duration = (
            duration == 0 if effect == "solid"
            else (duration == 0 or 2000 <= duration <= 30000) if effect == "music_sync"
            else (1000 if effect == "fade_in" else 2000) <= duration <= 30000
        )
        if not isinstance(effect, str) or effect not in EFFECTS or type(duration) is not int or not valid_duration:
            raise ValueError("INVALID_LIGHTING")
        result.update(effect=effect, duration_ms=duration)
    return result


def options(body):
    if "lighting" not in body:
        return {}
    if body.get("device") != "rgb" or body.get("state") not in {"on", "off"}:
        raise ValueError("INVALID_LIGHTING")
    return {"lighting": settings(body["lighting"])}


def ready(gateway):
    """Reject old coupled firmware even if its legacy rgb_ready flag is true."""
    t = gateway.get("telemetry") or {}
    rgb = t.get("rgb") or {}
    return (gateway.get("rgb_separate_control_supported") is True
            and gateway.get("rgb_control_version") == 2
            and t.get("devkit_online") is True
            and t.get("rgb_control_version") == 2
            and t.get("rgb_separate_control") is True
            and isinstance(rgb, dict) and rgb.get("supported") is True
            and rgb.get("ready") is True)
