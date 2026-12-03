# Security boundary

<!-- Replace this section with the product's actual boundary before
implementing mutations: authorized roots/tenants, subjects, side effects and a
real reporting channel. -->

The product exposes read-only tools plus two socket writes into the service's
private SQLite database through the peer-UID-authorized Unix socket.
`rate_result` stores an orchestrator's rating; only `allowed_uids` (and the
service user), or exactly `rating_uids` when configured, may write it.
`record_task` stores a Run task record (labels, enums, counts and durations, no
task text); exactly the UIDs in `task_writer_uids` may call it, and only they
get the 64 KiB request frame. The ingest token is not involved in either. When
`quota_socket` is configured the service also reads Agent Quota's
`pace_snapshot`, after checking the server's kernel UID. It performs no other
mutation, external SaaS access or credential handling. Describe the
actual authorized roots, subjects and side effects before implementing
mutations. Tool annotations and caller-supplied actor labels are not
authentication.

Do not publish secrets or raw user content in logs, snapshots or evidence.
Report security concerns privately to the repository owner; establish a real
reporting channel before public distribution.
