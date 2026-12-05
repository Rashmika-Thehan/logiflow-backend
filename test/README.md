# LogiFlow test suite

Three layers, from fastest to most realistic:

| Layer | Files | What runs | Needs |
|---|---|---|---|
| Unit | `apps/**/src/**/*.spec.ts` | one class, dependencies mocked | nothing |
| Component | `apps/<service>/test/*.component-spec.ts` | **one service** in-process: its real Nest module, real Postgres and Redis; Kafka replaced by an in-memory bus; calls to other services answered by a stubbed `fetch` | test infrastructure |
| Integration | `test/integration/*.int-spec.ts` | **the whole system** in Docker, driven only through the API gateway, the way the apps use it | the full test stack |

## Running

```bash
# Unit tests (as before)
pnpm test

# Component tests: start the infrastructure once, then run them as often as you like
pnpm test:stack:up --infra-only
pnpm test:component                          # all services, ~1.5 min
pnpm test:component apps/dispatch-service    # one service

# Integration tests: builds and starts all 7 services (first build takes a while)
pnpm test:stack:up                           # add --no-build to reuse the images
pnpm test:integration                        # ~10 min: real timers (offer timeouts, no-driver wait)
pnpm test:integration -t "Core delivery"     # one workflow

pnpm test:stack:logs dispatch-service        # follow a service's logs
pnpm test:stack:down                         # stop everything and delete all test data
```

Emails sent during tests can be read at http://localhost:18025 (Mailpit).

## The test stack (`docker/docker-compose.test.yml`)

Its own compose project (`logiflow-test`), so it runs next to a dev setup without clashing:

| | host port | notes |
|---|---|---|
| API gateway | 13000 | `TRUST_PROXY_HOPS=1` (see below) |
| Postgres | 15432 | service DBs + `*_ct` DBs for component tests; data on tmpfs |
| Redis | 16379 | used by the running services |
| Redis (component) | 16380 | used by component tests only, so the two suites never share queues |
| Mailpit | 18025 (UI/API), 11025 (SMTP) | captures every email |
| Kafka, MongoDB | — | internal only; topics are created up front, auto-creation is off |

All secrets in it are fake and inline: no `.env` is needed. Timers are shortened: offers expire
after 15s, and a shipment with no driver waits 75s (instead of 10 min) before it fails.

## Writing tests

**Integration** (`test/support/`):

- `fixtures.ts` builds actors through the public API: `registerBusiness()` (org + admin + branch),
  `onboardDriver(biz)` (invite → accept → profile → vehicle → license → AVAILABLE),
  `createShipment(biz)`, and waiters such as `waitForOffer`, `waitForShipmentStatus`, `waitForAlert`.
- Every test creates its own organization, so dispatch only sees that test's drivers.
- The system is event-driven: never `sleep` for an effect; poll for it with `eventually(...)`.
- Each `Api` client sends its own `X-Forwarded-For`, so rate limits and the login lockout count each
  simulated user separately (the gateway trusts one proxy hop in the test stack). No `Origin` header
  is sent (the gateway rejects writes from unknown origins).
- Codes that only exist in emails (invite links, delivery OTP) are read from Mailpit (`mailpit.ts`).

**Component** (`test/component/`):

- `startService({ module, service, validation })` boots the service like its `main.ts` does.
- `bus.deliver(topic, envelope)` plays another service's event into this service's consumers;
  `bus.waitFor(topic, type, match)` waits for what this service published (outboxes poll every 2s).
- `tokenFor(user)` / `auth(user)` sign access tokens exactly like identity-service; `newTenant()`
  gives a fresh tenant with an admin, a dispatcher and drivers.
- `stubFetch(handler)` answers calls to `IDENTITY_URL` / `SHIPMENT_URL`; any other outbound call fails the test.
- Databases are not wiped between runs: create your own tenant/users/emails in every test.

Before each run, `global-setup.ts` runs `prisma generate` for every service (the committed clients
only carry a Windows engine) and `prisma migrate deploy` on the `*_ct` databases.
`prisma generate` rewrites the committed files under `apps/*/generated/prisma`; don't commit those changes.

## Known issues the suite documents

- `POST /auth/refresh` always answers 401 ("Token has been revoked"): `refresh()` claims the token's
  jti in Redis, then checks whether that same jti is blacklisted. The test is marked `it.failing`; when
  the bug is fixed it will start failing, so switch it to `it`.
- A driver's REJECT is not acted on by dispatch (it only consumes `AssignmentAccepted` and
  `DriverUnassigned` from `driver.events`): the shipment moves to the next driver only when the
  offer's timer runs out.
