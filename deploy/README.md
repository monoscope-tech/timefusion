# Production deployment topology

TimeFusion must not publish TCP 5432 in Docker host mode. A single-node Swarm
cannot schedule a start-first replacement while the predecessor owns the same
host-mode port. `srv-timefusion-pgwire-proxy` owns that stable external port
and forwards to TimeFusion's overlay-network VIP instead.

Production proxy state:

- service: `srv-timefusion-pgwire-proxy`
- network: `captain-overlay-network`
- config: `timefusion-pgwire-proxy-v1`
- image: `haproxy@sha256:7c8dac975b9def049d6585b7efe865486acaa7b6ec5e74eec45f08fde8bb2ad4`
- published port: TCP 5432, host mode
- backend: `srv-captain--timefusion:5432`

PGWire authenticates one shared password sent in cleartext, and the proxy
forwards plain TCP. Keep the host firewall dropping public 5432 so only the
application hosts and the Access tunnel reach it, or set
`PGWIRE_TLS_CERT_PATH` + `PGWIRE_TLS_KEY_PATH` so TimeFusion terminates TLS.
Rotate `PGWIRE_PASSWORD` if 5432 was ever reachable from outside.

The CapRover app exposes PGWire to the overlay on TCP 5432. The service
override in `caprover-service-override.yml` records the production resource
limits. Swarm uses **stop-first** for both updates and rollbacks. The stable
proxy keeps the port but clients can lose access during the switch.

The workflow calls `HANDOFF` before updating the service. This fences new
writes and maintenance claims, waits for admitted writers and drains the
finite tail while reads continue. A failed drain aborts deployment. If the
orchestrator disappears, the five-minute lease reopens writes and claims
unless shutdown or a newer lease owns the fence.

The replacement requires the exclusive WAL lock. PGWire can return `57P03`
until recovery finishes. Check the actual running image digest, WAL replay,
the longest interval without a successful query (30 s budget) and the two-minute
soak. A failed first task can leave Swarm reporting a paused update even when
the replacement is serving. Check both the task history and client probes.

The HAProxy configuration deployed in Docker config
`timefusion-pgwire-proxy-v1` is recorded in `timefusion-pgwire-proxy.cfg`.
Docker Swarm persists both the service and config across daemon and host
restarts. Keep the proxy independent of the TimeFusion CapRover app so an app
deployment cannot replace the external listener.
