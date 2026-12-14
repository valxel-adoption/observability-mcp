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
import sys
from pathlib import Path

import httpx
import yaml

from .config import Observability, load_config


def push(url: str, facts: list[dict], client: httpx.Client | None = None) -> dict:
    key = os.environ.get("VALXEL_ESTATE_MAPPER_API_KEY")
    if not key:
        raise RuntimeError("VALXEL_ESTATE_MAPPER_API_KEY is not set")
    http = client or httpx.Client(timeout=60)
    resp = http.post(f"{url.rstrip('/')}/v1/estate/runtime", json=facts, headers={"Authorization": f"Bearer {key}"})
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
            facts = [f.model_dump(mode="json") for f in obs.runtime_facts(args.window)]
            if args.push:
                result = push(args.push, facts, client)
                print(json.dumps({"pushed": len(facts), "estate_mapper": result}))
            else:
                json.dump(facts, sys.stdout, indent=1)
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
        print(f"valxel-obs: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
