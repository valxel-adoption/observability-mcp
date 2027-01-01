import httpx
import pytest

from valxel_obs.cli import push


def test_projected_token_rotation_and_fail_closed(tmp_path, monkeypatch):
    token = tmp_path / "publisher"
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_API_KEY", "old")
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_TOKEN_FILE", str(token))
    calls = []

    def receive(request):
        calls.append((request.headers["authorization"], request.headers["x-valxel-workspace"]))
        return httpx.Response(200, json={"facts": 1})

    with httpx.Client(transport=httpx.MockTransport(receive)) as client:
        headers = {"X-Valxel-Workspace": "orders"}
        for value in ("first", "next"):
            token.write_text(value + "\n")
            assert push("https://mapper", {}, client, headers)["facts"] == 1
        with pytest.raises(ValueError):
            push("http://mapper", {}, client, headers)
        token.write_text("")
        with pytest.raises(RuntimeError):
            push("https://mapper", {}, client, headers)
        token.unlink()
        with pytest.raises(FileNotFoundError):
            push("https://mapper", {}, client, headers)
    assert calls == [("Bearer first", "orders"), ("Bearer next", "orders")]
