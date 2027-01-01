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


def test_the_pods_token_is_traded_for_the_publishing_one_and_never_sent_to_the_mapper(tmp_path, monkeypatch):
    token = tmp_path / "token"
    token.write_text("pod-identity")
    exchange = "http://valxel-api.valxel.svc.cluster.local:8080/internal/estate-mapper/publisher-token"
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_TOKEN_FILE", str(token))
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_TOKEN_URL", exchange)
    monkeypatch.setenv("VALXEL_MESH_MTLS", "1")
    seen, status = [], 200

    def receive(request):
        seen.append((str(request.url), request.headers["authorization"]))
        if request.url.path.startswith("/internal/"):
            return httpx.Response(status, json={"access_token": "publish-only"})
        return httpx.Response(200, json={"facts": 1})

    with httpx.Client(transport=httpx.MockTransport(receive)) as client:
        assert push("http://estate-mapper:8080", {}, client)["facts"] == 1
        assert seen == [
            (exchange, "Bearer pod-identity"),
            ("http://estate-mapper:8080/v1/estate/runtime", "Bearer publish-only"),
        ]
        status = 403
        with pytest.raises(httpx.HTTPStatusError):  # refused: nothing is sent, and no other key is tried
            push("http://estate-mapper:8080", {}, client)
        assert len(seen) == 3


@pytest.mark.parametrize("mesh", ["", "1"])
def test_plain_http_never_leaves_the_cluster(tmp_path, monkeypatch, mesh):
    token = tmp_path / "token"
    token.write_text("pod-identity")
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_TOKEN_FILE", str(token))
    monkeypatch.setenv("VALXEL_MESH_MTLS", mesh)

    def never(request):
        raise AssertionError(f"sent to {request.url}")

    with httpx.Client(transport=httpx.MockTransport(never)) as client:
        for url in ("http://mapper.example", "http://estate-mapper.evil.example", "http://x.svc.cluster.local.evil"):
            with pytest.raises(ValueError):
                push(url, {}, client)
        monkeypatch.setenv("VALXEL_ESTATE_MAPPER_TOKEN_URL", "http://tool.example/internal")
        with pytest.raises(ValueError):
            push("https://mapper.example", {}, client)
        if not mesh:
            monkeypatch.delenv("VALXEL_ESTATE_MAPPER_TOKEN_URL")
            with pytest.raises(ValueError):
                push("http://estate-mapper:8080", {}, client)
