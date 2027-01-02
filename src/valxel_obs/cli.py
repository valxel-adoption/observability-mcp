"""valxel-obs: runtime facts for Estate Mapper, the test-data profile, and the MCP server.

valxel-obs runtime --config obs.yaml                          # print runtime facts
valxel-obs runtime --config obs.yaml --push https://estate-mapper   # send them to Estate Mapper (nightly)
valxel-obs profile --config obs.yaml --out testdata/profile.yaml
valxel-obs mcp --config obs.yaml                              # MCP tools over stdio
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from pathlib import Path

import httpx
import yaml

from .config import Observability, load_config

EXCHANGE = "/internal/estate-mapper/publisher-token"  # the tool's route, and where it runs in its own chart
EXCHANGED = {"VALXEL_ESTATE_MAPPER_IDENTITY_FILE", "VALXEL_ESTATE_MAPPER_TOKEN_URL"}
SCOPED = EXCHANGED | {"VALXEL_ESTATE_MAPPER_TOKEN_FILE"}  # any of these: the shared key is never used
TOOL = re.compile(r"[a-z0-9-]+-api\.[a-z0-9-]+\.svc\.cluster\.local")
MAPPER = re.compile(r"estate-mapper")


def encrypted(url: str, service: re.Pattern[str]) -> bool:
    """https, or plain http to this one in-cluster service when the mesh encrypts it (the tool's chart says so)."""
    at = httpx.URL(url)
    meshed = os.environ.get("VALXEL_MESH_MTLS") == "1" and service.fullmatch(at.host) is not None
    return at.scheme == "https" or (at.scheme == "http" and meshed)


def traded(http: httpx.Client) -> str:
    """This pod's own token, traded at the tool for a few minutes' permission to publish. The tool may first have
    to start Estate Mapper, so it can take a few minutes to answer. The pod's token goes nowhere else."""
    url = os.environ.get("VALXEL_ESTATE_MAPPER_TOKEN_URL", "").strip()
    if not encrypted(url, TOOL) or httpx.URL(url).path != EXCHANGE:
        raise ValueError(
            "VALXEL_ESTATE_MAPPER_TOKEN_URL must be the tool's token exchange, over an encrypted connection"
        )
    resp = http.post(
        url, headers={"Authorization": f"Bearer {_secret('VALXEL_ESTATE_MAPPER_IDENTITY_FILE')}"}, timeout=240
    )
    resp.raise_for_status()
    if not (token := resp.json().get("access_token")):
        raise RuntimeError("the token exchange gave no token")
    return token


def _secret(name: str) -> str:
    """Read at dispatch, since it rotates. A broken projection never falls back to a shared key."""
    if not (value := Path(os.environ[name]).read_text().strip()):
        raise RuntimeError("empty runtime publisher credential")
    return value


def push(url: str, facts: dict, client: httpx.Client | None = None, headers: dict | None = None) -> dict:
    if client is None:
        with httpx.Client(timeout=60) as http:
            return push(url, facts, http, headers)
    exchange = EXCHANGED & os.environ.keys()
    if SCOPED & os.environ.keys():
        if not encrypted(url, MAPPER):
            raise ValueError("scoped publication requires an encrypted connection")
        if len(exchange) == 1:
            raise ValueError("the token exchange needs both VALXEL_ESTATE_MAPPER_IDENTITY_FILE and _TOKEN_URL")
        key = traded(client) if exchange else _secret("VALXEL_ESTATE_MAPPER_TOKEN_FILE")
    else:
        key = os.environ.get("VALXEL_ESTATE_MAPPER_API_KEY")
        if not key:
            raise RuntimeError("VALXEL_ESTATE_MAPPER_API_KEY is not set")
    http = client
    resp = http.post(
        f"{url.rstrip('/')}/v1/estate/runtime",
        json=facts,
        headers={**(headers or {}), "Authorization": f"Bearer {key}"},
    )
    resp.raise_for_status()
    return resp.json()


def main(argv: list[str] | None = None, obs: Observability | None = None, client: httpx.Client | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="valxel-obs", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    rt = sub.add_parser("runtime", help="runtime facts: edges seen at runtime")
    rt.add_argument("--config", required=True)
    rt.add_argument("--window", help="override the config's window (7d, 24h, 30m)")
    rt.add_argument(
        "--push", metavar="ESTATE_MAPPER_URL", help="send the facts to Estate Mapper instead of printing them"
    )

    pr = sub.add_parser("profile", help="the domain's test-data profile")
    pr.add_argument("--config", required=True)
    pr.add_argument("--window")
    pr.add_argument("--out", help="write YAML here (testdata/profile.yaml) instead of printing it")

    mc = sub.add_parser("mcp", help="serve the read-only MCP tools over stdio")
    mc.add_argument("--config", required=True)

    args = parser.parse_args(argv)
    if args.command == "mcp":  # the long-running server: JSON logs, and telemetry when configured
        from . import telemetry

        telemetry.json_logs(logging.DEBUG if args.verbose else logging.INFO)
        telemetry.setup()
    else:
        logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING)
    try:
        obs = obs or Observability(load_config(args.config))
        if args.command == "runtime":
            if args.push:
                from .refresh import deliver

                payload, result = deliver(obs, args.window, args.push, client, push)
                print(
                    json.dumps(
                        {"pushed": sum(len(src["facts"]) for src in payload["sources"]), "estate_mapper": result}
                    )
                )
            else:
                json.dump([f.model_dump(mode="json") for f in obs.runtime_facts(args.window)], sys.stdout, indent=1)
                print()
            return 0
        if args.command == "profile":
            text = yaml.safe_dump(obs.profile(args.window), sort_keys=False, allow_unicode=True)
            if args.out:
                Path(args.out).parent.mkdir(parents=True, exist_ok=True)
                Path(args.out).write_text(text)
            else:
                sys.stdout.write(text)
            return 0
        from .server import build_server

        build_server(obs).run()
        return 0
    except (ValueError, KeyError, RuntimeError, httpx.HTTPError, OSError) as exc:
        if args.command == "runtime" and args.push:
            detail = (
                "VALXEL_ESTATE_MAPPER_API_KEY is not set"
                if not SCOPED & os.environ.keys() and not os.environ.get("VALXEL_ESTATE_MAPPER_API_KEY")
                else type(exc).__name__
            )
            print(f"valxel-obs: {detail}", file=sys.stderr)
        else:
            print(f"valxel-obs: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
