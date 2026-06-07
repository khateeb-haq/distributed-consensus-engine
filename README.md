# Resilient State Machine Replication (Paxos & PBFT)

This repository provides a minimal scaffold for the assignment: a set of Python-based nodes implementing simplified Paxos and PBFT logic, an adversary node, a client, Docker packaging, and a chaos script using Toxiproxy.

Quick start:

1. Build and start the cluster:

```bash
docker-compose build
docker-compose up
```

2. Run chaos script (requires Toxiproxy running at localhost:8474):

```bash
./chaos_test.sh
```

Notes: This is a pedagogical scaffold. The implementations are intentionally concise and will need extension and hardening for full assignment requirements (durable leader election, full Paxos safety proofs, PBFT cryptographic verification, adversary behavior coverage, logging, and reporting).
