import re
from typing import Any, cast
from urllib.parse import parse_qsl, urlsplit


PRIVATE = re.compile(r'(token|secret|password|authorization|api.?(?:key|hash)|auth.?key|cookie|session|header|^approval$)',
                     re.I)
SOURCE_KEYS = {'url', 'publication_url', 'source_url'}
CREDENTIAL = re.compile(
    r'''(?ix)
    (\b(?:api[-_ ]?(?:key|hash)|auth[-_ ]?key|(?:access[-_ ]|sandbox[-_ ]|session[-_ ])?token|
    password|session[-_ ]?(?:key|string))["']?\s*[:=]\s*)
    (?:"[^"\n]*"|'[^'\n]*'|[^\s,;}"']+)
    '''
)


def visible(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: source_url(item) if key in SOURCE_KEYS else visible(item)
                for key, item in value.items() if not PRIVATE.search(key)}
    if isinstance(value, list):
        return [visible(item) for item in value]
    if isinstance(value, str):
        value = re.sub(r'(?i)Bearer\s+[^\s"\x27,}]+', 'Bearer [скрыто]', value)
        value = re.sub(r'(?i)\bsk-(?:or-v1-)?[a-z\d_-]{20,}', '[скрыто]', value)
        return CREDENTIAL.sub(r'\1[скрыто]', value)
    return value


def source_url(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        url = urlsplit(value)
        if (url.scheme in ('https', 'http') and url.hostname and not url.username and not url.password
                and not any(PRIVATE.search(key) or key.lower() == 'auth' for key, _ in parse_qsl(url.query, True))):
            return cast(str, visible(value))
    except ValueError:
        pass
    return None
