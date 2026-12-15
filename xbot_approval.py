#!/usr/bin/env python3
"""xbot_approval: CLI for the xbot operator-approval broker.

Uses the same SQLite broker contract as the gateway Matrix/Telegram transports:
the local Unix uid must match the configured ``XBOT_APPROVAL_CLI_UID`` identity.
The gateway adapter picks up approved requests on its short maintenance loop and
re-runs every X gate before dispatching the restricted turn.

Examples:
  python3 xbot_approval.py list
  python3 xbot_approval.py show <request_id>
  python3 xbot_approval.py approve <request_id>
  python3 xbot_approval.py deny <request_id>
  python3 xbot_approval.py expire
  python3 xbot_approval.py recover
"""
from __future__ import annotations

import argparse
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approvals  # noqa: E402


def _cmd_identity(cfg: dict) -> dict:
    return (cfg.get("identities") or {}).get("cli") or {}


def _cli_decide(request_id: str, action: str, cfg: dict | None = None, broker=None) -> dict:
    cfg = cfg if cfg is not None else xbot_approvals.load_config()
    broker = broker or xbot_approvals.ApprovalBroker(config=cfg)
    actor = xbot_approvals.cli_actor()
    identity = _cmd_identity(cfg)
    if identity.get("chat_id"):
        actor["chat_id"] = str(identity["chat_id"])
    result = broker.decide(request_id, action, actor, config=cfg)
    return result


def _print_list(records: list[dict], as_json: bool = False) -> None:
    if as_json:
        print(json.dumps(records, indent=2))
        return
    if not records:
        print("no approval requests")
        return
    for record in records:
        print(
            f"{record.get('request_id')}  {record.get('status'):<16} "
            f"tweet={record.get('tweet_id')} @{record.get('author_username')} "
            f"expires={int(record.get('expires_at') or 0)}"
        )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="xbot operator approval broker CLI")
    parser.add_argument("--json", action="store_true", help="print JSON results")
    sub = parser.add_subparsers(dest="command", required=True)

    p_list = sub.add_parser("list", help="list pending approval requests")
    p_list.add_argument("--all", action="store_true", help="show recent requests in every state")
    p_list.add_argument("--limit", type=int, default=50)

    p_show = sub.add_parser("show", help="show one request and its safe prompt view")
    p_show.add_argument("request_id")

    p_approve = sub.add_parser("approve", help="approve one request")
    p_approve.add_argument("request_id")

    p_deny = sub.add_parser("deny", help="deny one request")
    p_deny.add_argument("request_id")

    sub.add_parser("expire", help="expire stale pending/approved requests")
    sub.add_parser("recover", help="recover crash-interrupted broker states fail-closed")

    args = parser.parse_args(argv)
    cfg = xbot_approvals.load_config()
    broker = xbot_approvals.ApprovalBroker(config=cfg)

    if args.command == "list":
        if args.all:
            records = broker.list_requests(limit=args.limit)
        else:
            records = broker.list_pending(limit=args.limit)
        _print_list(records, as_json=args.json)
        return 0

    if args.command == "show":
        record = broker.get_request(args.request_id)
        if record is None:
            print(json.dumps({"ok": False, "error": "not_found"}, indent=2) if args.json
                  else "not found", file=sys.stderr)
            return 1
        if args.json:
            out = dict(record)
            out["prompt"] = xbot_approvals.format_prompt(record)
            out["audit"] = broker.audit_for(args.request_id)
            print(json.dumps(out, indent=2))
        else:
            print(xbot_approvals.format_prompt(record))
            print("")
            print(f"Status: {record.get('status')}")
            if record.get("reason"):
                print(f"Reason: {record.get('reason')}")
            if record.get("decision"):
                print(f"Decision: {record.get('decision')}")
        return 0

    if args.command in ("approve", "deny"):
        action = "approve" if args.command == "approve" else "deny"
        result = _cli_decide(args.request_id, action, cfg=cfg, broker=broker)
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            print(xbot_approvals.format_decision_ack(action, result))
        return 0 if result.get("ok") else 1

    if args.command == "expire":
        count = broker.expire_stale()
        print(json.dumps({"expired": count}, indent=2) if args.json else f"expired {count} request(s)")
        return 0

    if args.command == "recover":
        counts = broker.recover()
        print(json.dumps(counts, indent=2) if args.json else
              f"recovered: failed={counts.get('failed', 0)} expired={counts.get('expired', 0)}")
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
