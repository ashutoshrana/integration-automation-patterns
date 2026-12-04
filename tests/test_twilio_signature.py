"""Twilio signature vectors published in twilio-python's RequestValidator tests."""

from integration_automation_patterns import TwilioRequestValidator
from integration_automation_patterns.twilio_signature import HMAC_SHA256, signature_algorithm

TOKEN = "12345"
URI = "https://mycompany.com/myapp.php?foo=1&bar=2"
PARAMS = {
    "CallSid": "CA1234567890ABCDE",
    "Digits": "1234",
    "From": "+14158675309",
    "To": "+18005551212",
    "Caller": "+14158675309",
}
EXPECTED = "RSOYDt4T1cUTdK1PDd93/VVr8B8="
BODY = '{"property": "value", "boolean": true}'
BODY_HASH = "0a1ff7634d9ab3b95db5c9a2dfe9416e41502b283a80c7cf19632632f96e6620"
BODY_URI = URI + "&bodySHA256=" + BODY_HASH


def test_official_form_signature_and_ports():
    validator = TwilioRequestValidator(TOKEN)
    assert validator.compute_signature(URI, PARAMS) == EXPECTED
    assert validator.validate(URI, PARAMS, EXPECTED)
    assert validator.validate(URI.replace(".com", ".com:1234"), PARAMS, EXPECTED)
    assert validator.validate(URI, PARAMS, "kvajT1Ptam85bY51eRf/AJRuM3w=")
    http_uri = URI.replace("https", "http")
    assert validator.validate(http_uri, PARAMS, "0ZXoZLH/DfblKGATFgpif+LLRf4=")
    assert validator.validate(
        http_uri.replace(".com", ".com:1234"),
        PARAMS,
        "Zmvh+3yNM1Phv2jhDCwEM3q5ebU=",
    )
    assert not validator.validate(URI, {**PARAMS, "Digits": "9999"}, EXPECTED)


def test_official_json_body_and_sha256_shared_key():
    validator = TwilioRequestValidator(TOKEN)
    assert validator.validate(BODY_URI, BODY, "a9nBmqA0ju/hNViExpshrM61xv4=")
    assert not validator.validate(BODY_URI, "{}", "a9nBmqA0ju/hNViExpshrM61xv4=")
    assert not validator.validate(URI, BODY, EXPECTED)
    signature = validator.compute_signature(URI, PARAMS, HMAC_SHA256)
    settings = "key=webhooks_sharedkey_1,algorithm=HMAC_SHA256"
    assert validator.validate(URI, PARAMS, signature, signature_settings=settings)
    assert not validator.validate(URI, PARAMS, signature)
    assert not validator.validate(URI, PARAMS, EXPECTED, algorithm="HMAC_SHA512")
    assert signature_algorithm(" key=k , algorithm = HMAC_SHA256 ") == HMAC_SHA256
    assert signature_algorithm(None) == "HMAC_SHA1"


def test_repeated_form_values_are_sorted_once():
    validator = TwilioRequestValidator(TOKEN)

    class Multi:
        def __init__(self):
            self._values = {
                "Sid": ["CA123"],
                "SidAccount": ["AC123"],
                "Digits": ["5678", "1234", "1234"],
            }

        def __iter__(self):
            return iter(self._values)

        def getall(self, name):
            return self._values[name]

    assert validator.compute_signature(URI, Multi()) == "IK+Dwps556ElfBT0I3Rgjkr1wJU="
