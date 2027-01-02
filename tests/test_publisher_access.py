import httpx
import pytest

from valxel_obs.cli import main, push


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


EXCHANGE = "http://valxel-api.valxel.svc.cluster.local:8080/internal/estate-mapper/publisher-token"
MAPPER = "http://estate-mapper:8080"


@pytest.fixture
def pod(tmp_path, monkeypatch):
    """A publisher's pod as the tool's chart sets it up."""
    (tmp_path / "identity").write_text("pod-identity\n")
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_API_KEY", "old")
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_IDENTITY_FILE", str(tmp_path / "identity"))
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_TOKEN_URL", EXCHANGE)
    monkeypatch.setenv("VALXEL_MESH_MTLS", "1")
    return monkeypatch


def never(request):
    raise AssertionError(f"sent to {request.url}")


def refused(url=MAPPER):
    with httpx.Client(transport=httpx.MockTransport(never)) as client, pytest.raises((ValueError, RuntimeError)):
        push(url, {}, client)


def test_the_pods_token_goes_only_to_the_tool_and_the_traded_one_only_to_the_mapper(pod):
    seen, answer = [], httpx.Response(200, json={"access_token": "publish-only"})

    def receive(request):
        seen.append((str(request.url), request.headers["authorization"]))
        return answer if request.url.path.startswith("/internal/") else httpx.Response(200, json={"facts": 1})

    with httpx.Client(transport=httpx.MockTransport(receive)) as client:
        assert push(MAPPER, {}, client)["facts"] == 1
        assert seen == [(EXCHANGE, "Bearer pod-identity"), (MAPPER + "/v1/estate/runtime", "Bearer publish-only")]
        # Refused, redirected or empty: nothing is sent to the mapper, and no other key is tried.
        for reply in (
            httpx.Response(403),
            httpx.Response(307, headers={"location": MAPPER}),
            httpx.Response(200, json={"access_token": ""}),
        ):
            answer = reply
            seen.clear()
            with pytest.raises((httpx.HTTPStatusError, RuntimeError)):
                push(MAPPER, {}, client)
            assert [url for url, _ in seen] == [EXCHANGE]


@pytest.mark.parametrize("url", ["", "  ", None])
def test_a_pod_identity_without_an_exchange_sends_nothing(pod, url, tmp_path):
    pod.delenv("VALXEL_ESTATE_MAPPER_TOKEN_URL")
    if url is not None:
        pod.setenv("VALXEL_ESTATE_MAPPER_TOKEN_URL", url)
    refused()
    # Nor does the pod's identity go out as a ready-made token when an exchange was meant.
    if url is not None:
        pod.delenv("VALXEL_ESTATE_MAPPER_IDENTITY_FILE")
        pod.setenv("VALXEL_ESTATE_MAPPER_TOKEN_FILE", str(tmp_path / "identity"))
        refused()


def test_plain_http_reaches_only_each_steps_own_service_inside_the_mesh(pod):
    tool = EXCHANGE.partition("/internal/")[0]
    for mapper in ("http://mapper.example", "http://estate-mapper.evil.example", "http://redis:6379", tool):
        refused(mapper)
    path = EXCHANGE.removeprefix(tool)
    for exchange in (
        MAPPER + path,
        "http://redis" + path,
        "http://valxel-api.evil.example" + path,
        "http://valxel-api.valxel.svc.cluster.local.evil" + path,
        tool + "/elsewhere",
    ):
        pod.setenv("VALXEL_ESTATE_MAPPER_TOKEN_URL", exchange)
        refused()
    pod.setenv("VALXEL_ESTATE_MAPPER_TOKEN_URL", EXCHANGE)
    pod.setenv("VALXEL_MESH_MTLS", "")
    refused()
    refused("https://mapper.example")


def test_a_refused_exchange_says_so_and_not_that_a_key_is_missing(pod, monkeypatch, capsys):
    monkeypatch.delenv("VALXEL_ESTATE_MAPPER_API_KEY")
    monkeypatch.setattr("valxel_obs.refresh.deliver", lambda obs, window, url, client, push: push(url, {}, client))
    with httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(401))) as client:
        assert main(["runtime", "--config", "x", "--push", MAPPER], obs=object(), client=client) == 1
    err = capsys.readouterr().err
    assert "HTTPStatusError" in err and "pod-identity" not in err
