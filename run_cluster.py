#!/usr/bin/env python3
"""
Run a single Raft node as a standalone process.

Usage:
    python run_cluster.py --id node1 --port 9001 --cluster node1:9001,node2:9002,node3:9003

Start one process per line like this (different --id / --port) on the same
host, or on different hosts by changing the host part of --cluster.
"""
import argparse
import asyncio
import logging
import signal

from raft.server import RaftServer


def parse_cluster(spec: str, host: str):
    peers = {}
    for part in spec.split(","):
        node_id, port = part.split(":")
        peers[node_id] = (host, int(port))
    return peers


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True, help="this node's id, e.g. node1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--cluster", required=True,
                         help="comma separated id:port list for the WHOLE cluster, e.g. node1:9001,node2:9002,node3:9003")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(message)s")

    peers = parse_cluster(args.cluster, args.host)
    server = RaftServer(args.id, args.host, args.port, peers)
    await server.start()
    print(f"[{args.id}] listening on {args.host}:{args.port}, cluster={list(peers.keys())}")

    stop_event = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass  # signal handlers unsupported on some platforms (e.g. Windows)

    await stop_event.wait()
    await server.stop()


if __name__ == "__main__":
    asyncio.run(main())
