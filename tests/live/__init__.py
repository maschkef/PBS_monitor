"""Live read-only smoke suite — opt-in via ``pytest -m live``.

Spins up the WebUI (standalone) or a docker-compose stack and verifies that:

- read-only guard rejects mutating routes with HTTP 403,
- all reading routes answer 200 with a valid schema, and
- ``python -m alerting.monitor`` runs once successfully without emitting any
  external ntfy / heartbeat traffic.
"""
