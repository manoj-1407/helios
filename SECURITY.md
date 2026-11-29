# security policy

## supported versions

helios is research-grade software, not production-ready. there is one supported version at any time: the current `main` branch.

| version | supported |
|---------|-----------|
| main    | yes       |
| any tag | no (snapshots only) |

## reporting a vulnerability

open a GitHub issue with the label `security`. do not post exploit code or key material in the issue.

for anything that could cause data loss or authentication bypass in a deployed helios instance, email the repo owner directly (see GitHub profile) with subject `[helios security]`. expect a response within 72 hours.

## known limitations (not vulnerabilities)

- raft rpc layer has no mutual tls. node-to-node traffic is unauthenticated. this is a known gap documented in POSITIONING.md.
- the `-auth` flag covers resp clients. it does not cover the dashboard http endpoints (`:8081`). run the dashboard behind a firewall or reverse proxy.
- no encryption at rest. disk contents are plaintext.

these are design gaps for a research project, not security issues to fix urgently.
