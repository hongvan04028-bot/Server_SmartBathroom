"""Music packet validation shared by the HTTP API, LAN hub and profiles."""
ACTIONS = {"play", "pause", "resume", "stop", "volume", "repeat", "mode"}
FIELDS = {"track", "volume", "repeat", "mode", "playlist", "query", "artist"}
MODES = {"sequential", "shuffle", "repeat_one"}
DEFAULT = {"enabled": False, "track": 1, "volume": 8, "repeat": False}


def legacy_volume(percent):
    return int((percent * 30 + 50) // 100)


def settings(value):
    if not isinstance(value, dict) or not set(DEFAULT) <= set(value) or set(value) - (set(DEFAULT) | {"query", "artist", "volume_percent"}):
        raise ValueError("Invalid music profile")
    if type(value["enabled"]) is not bool or type(value["repeat"]) is not bool:
        raise ValueError("Invalid music switches")
    if type(value["track"]) is not int or not 1 <= value["track"] <= 9999:
        raise ValueError("Music track must be 1..9999")
    if type(value["volume"]) is not int or not 0 <= value["volume"] <= 30:
        raise ValueError("Music volume must be 0..30")
    for field, maximum in (("query", 190), ("artist", 100)):
        if field in value and (not isinstance(value[field], str) or len(value[field]) > maximum
                              or any(ord(c) < 32 for c in value[field])):
            raise ValueError("Invalid online song metadata")
    out = dict(value)
    if 'volume_percent' in out:
        if type(out['volume_percent']) is not int or not 0 <= out['volume_percent'] <= 100:
            raise ValueError('Online volume must be 0..100')
        if legacy_volume(out['volume_percent']) != out['volume']:
            out['volume_percent'] = round(out['volume'] * 100 / 30)
    return out


def options(body):
    present = FIELDS & set(body)
    if body.get("device") != "music":
        if present:
            raise ValueError("Music options on another device")
        return {}
    action = body.get("state")
    required = {"play": {"track", "volume", "repeat"}, "volume": {"volume"}, "repeat": {"repeat"},
                "mode": {"mode", "playlist"}}.get(action, set())
    if action == "play" and ("mode" in body or "playlist" in body):
        required = required | {"mode", "playlist"}
    if action == "play":
        required |= {k for k in ("query", "artist") if k in body}
    if action not in ACTIONS or present != required or "target_percent" in body:
        raise ValueError("Invalid music action/options")
    values = {k: body[k] for k in present}
    if "track" in values and (type(values["track"]) is not int or not 1 <= values["track"] <= 9999):
        raise ValueError("Invalid music track")
    if "volume" in values and (type(values["volume"]) is not int or not 0 <= values["volume"] <= 30):
        raise ValueError("Invalid music volume")
    if "repeat" in values and type(values["repeat"]) is not bool:
        raise ValueError("Invalid music repeat")
    for field, maximum in (("query", 190), ("artist", 100)):
        if field in values and (not isinstance(values[field], str) or len(values[field]) > maximum
                               or any(ord(c) < 32 for c in values[field])):
            raise ValueError("Invalid online song metadata")
    if "mode" in values:
        tracks = values["playlist"]
        if not isinstance(values["mode"], str) or values["mode"] not in MODES or not isinstance(tracks, list) or not 1 <= len(tracks) <= 64:
            raise ValueError("Invalid playlist")
        if any(type(n) is not int or not 1 <= n <= 9999 for n in tracks) or len(set(tracks)) != len(tracks):
            raise ValueError("Invalid playlist IDs")
        if action == "play" and (values["track"] not in tracks or values["repeat"] != (values["mode"] == "repeat_one")):
            raise ValueError("Selected track/mode mismatch")
    return values
