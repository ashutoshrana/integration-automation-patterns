"""Twilio ``X-Twilio-Signature`` validation without the Twilio SDK.

The algorithm matches ``twilio.request_validator.RequestValidator`` as of the
2026 webhook security guide: HMAC-SHA1 over the exact URL plus sorted form
fields, or HMAC-SHA256 when ``X-Twilio-Webhooks-Signature-Settings`` names
that algorithm. JSON bodies are hashed as raw text and checked against the
``bodySHA256`` query parameter; their fields are not signed individually.

Twilio asks applications to use its SDK. This module is the dependency-free
equivalent for this package, including the SDK's port-added and port-removed
URL variants. Pass every received parameter. Twilio adds parameters without
notice, and a missing field changes the signature.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qs, urlparse

HMAC_SHA1 = "HMAC_SHA1"
HMAC_SHA256 = "HMAC_SHA256"
SIGNATURE_HEADER = "X-Twilio-Signature"
SIGNATURE_SETTINGS_HEADER = "X-Twilio-Webhooks-Signature-Settings"

_HASHES = {HMAC_SHA1: hashlib.sha1, HMAC_SHA256: hashlib.sha256}


def signature_algorithm(settings_header: str | None) -> str:
    """Return the algorithm named in the settings header, or HMAC-SHA1."""
    for part in (settings_header or "").split(","):
        name, separator, value = part.partition("=")
        if separator and name.strip() == "algorithm" and value.strip():
            return value.strip().upper()
    return HMAC_SHA1


def _string_values(params: Mapping[str, Any], name: str) -> list[str]:
    if hasattr(params, "getall"):
        raw = params.getall(name)
    elif hasattr(params, "getlist"):
        raw = params.getlist(name)
    else:
        raw = params[name]
        if isinstance(raw, (list, tuple)) and not isinstance(raw, str):
            raw = list(raw)
        else:
            raw = [raw]
    values: list[str] = []
    for value in raw:
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        elif not isinstance(value, str):
            raise TypeError("Twilio form values must be strings")
        values.append(value)
    return sorted(set(values))


def _signed_url(url: str, *, include_port: bool) -> str:
    parsed = urlparse(url)
    if include_port:
        if parsed.port:
            return parsed.geturl()
        port = 443 if parsed.scheme == "https" else 80
        return parsed._replace(netloc=f"{parsed.netloc}:{port}").geturl()
    if not parsed.port:
        return parsed.geturl()
    host = parsed.hostname or parsed.netloc.split(":")[0]
    return parsed._replace(netloc=host).geturl()


def _payload_text(body: str | bytes) -> str:
    if isinstance(body, bytes):
        return body.decode("utf-8")
    return body


class TwilioRequestValidator:
    """Validate one Twilio webhook signature.

    ``secret`` is the account auth token, or the shared-key secret named by
    ``X-Twilio-Webhooks-Signature-Settings``. ``validate`` returns False for a
    bad signature or an unsupported algorithm. It does not raise for a mismatch.
    """

    def __init__(self, secret: str) -> None:
        if not isinstance(secret, str) or not secret:
            raise ValueError("Twilio signing secret is required")
        self._secret = secret.encode("utf-8")

    def compute_signature(
        self,
        url: str,
        params: Mapping[str, Any] | None = None,
        algorithm: str | None = None,
    ) -> str:
        """Return the base64 HMAC for ``url`` and form ``params``."""
        hash_name = (algorithm or HMAC_SHA1).upper()
        digest = _HASHES.get(hash_name)
        if digest is None:
            raise ValueError(f"Unsupported webhook signature algorithm: {algorithm}")
        signed = url
        if params:
            for name in sorted(set(params)):
                for value in _string_values(params, name):
                    signed += name + value
        mac = hmac.new(self._secret, signed.encode("utf-8"), digest)
        return base64.b64encode(mac.digest()).decode("utf-8")

    def validate(
        self,
        url: str,
        params: Mapping[str, Any] | str | bytes | None,
        signature: str,
        algorithm: str | None = None,
        *,
        signature_settings: str | None = None,
    ) -> bool:
        """Return True when ``signature`` matches this request.

        A string or bytes ``params`` is a raw JSON body. It is accepted only
        when the URL's ``bodySHA256`` query value is the SHA-256 of that body.
        The signature then covers the URL alone, which already contains that
        query value.
        """
        chosen = algorithm if algorithm else signature_algorithm(signature_settings)
        if (chosen or HMAC_SHA1).upper() not in _HASHES:
            return False
        if not isinstance(signature, str) or not signature:
            return False

        body_ok = True
        form: Mapping[str, Any] | None
        if isinstance(params, (str, bytes)):
            parsed = urlparse(url)
            query = parse_qs(parsed.query)
            if "bodySHA256" not in query:
                return False
            digest = hashlib.sha256(_payload_text(params).encode("utf-8")).hexdigest()
            presented = query["bodySHA256"][0]
            body_ok = hmac.compare_digest(digest, presented)
            form = {}
        else:
            form = params or {}

        without_port = self.compute_signature(_signed_url(url, include_port=False), form, chosen)
        with_port = self.compute_signature(_signed_url(url, include_port=True), form, chosen)
        signed_ok = hmac.compare_digest(without_port, signature) or hmac.compare_digest(with_port, signature)
        return body_ok and signed_ok
