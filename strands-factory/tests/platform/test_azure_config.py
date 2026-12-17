"""Key Vault config loading, the Azure blob session store and the runtime bearer gate (no network)."""

from __future__ import annotations

import json
import sys
import types

import pytest

from strandly.core.config import Config


def _fake_azure(monkeypatch, secret_value):
    seen = {}

    class SecretClient:
        def __init__(self, vault_url, credential):
            seen["url"] = vault_url

        def get_secret(self, name):
            seen["name"] = name
            return types.SimpleNamespace(value=secret_value)

    identity = types.ModuleType("azure.identity")
    identity.DefaultAzureCredential = lambda: object()
    secrets = types.ModuleType("azure.keyvault.secrets")
    secrets.SecretClient = SecretClient
    for name, mod in {"azure": types.ModuleType("azure"), "azure.identity": identity,
                      "azure.keyvault": types.ModuleType("azure.keyvault"), "azure.keyvault.secrets": secrets}.items():
        monkeypatch.setitem(sys.modules, name, mod)
    return seen


def test_key_vault_secret_is_merged_under_the_environment(monkeypatch):
    seen = _fake_azure(monkeypatch, json.dumps({"STRANDLY_GITHUB_TOKEN": "gh", "STRANDLY_MODEL": "from-vault"}))
    cfg = Config.load({"STRANDLY_KEY_VAULT_URL": "https://kv.vault.azure.net", "STRANDLY_MODEL": "from-env"})
    assert seen == {"url": "https://kv.vault.azure.net", "name": "strandly-config"}
    assert cfg.get("STRANDLY_GITHUB_TOKEN") == "gh"
    assert cfg.get("STRANDLY_MODEL") == "from-env"  # process env wins, as with Secrets Manager


def test_key_vault_secret_must_be_a_json_object(monkeypatch):
    _fake_azure(monkeypatch, "[1]")
    with pytest.raises(ValueError, match="JSON object"):
        Config.load({"STRANDLY_KEY_VAULT_URL": "https://kv.vault.azure.net"})


def test_azure_runtime_refuses_to_serve_without_a_token(monkeypatch):
    from strandly.platform.auth import install

    monkeypatch.delenv("STRANDLY_RUNTIME_TOKEN", raising=False)
    with pytest.raises(RuntimeError, match="STRANDLY_RUNTIME_TOKEN"):
        install(object(), "azure")
    install(object(), "aws")  # AgentCore authenticates callers itself


def test_bearer_gate_allows_ping_and_rejects_bad_tokens():
    import asyncio

    from strandly.platform.auth import BearerTokenMiddleware

    async def run(path, auth):
        sent = []

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})

        async def send(msg):
            sent.append(msg)

        headers = [(b"authorization", auth.encode())] if auth else []
        await BearerTokenMiddleware(app, "s3cret")({"type": "http", "path": path, "headers": headers}, None, send)
        return sent[0]["status"]

    assert asyncio.run(run("/ping", None)) == 200
    assert asyncio.run(run("/invocations", None)) == 401
    assert asyncio.run(run("/invocations", "Bearer nope")) == 401
    assert asyncio.run(run("/invocations", "Bearer s3cret")) == 200


def test_http_runtime_urls_are_recognised():
    from strandly.ops.runtime_client import is_http_runtime

    assert is_http_runtime("https://agent.example.azurecontainerapps.io")
    assert not is_http_runtime("arn:aws:bedrock-agentcore:us-east-1:1:runtime/x")
