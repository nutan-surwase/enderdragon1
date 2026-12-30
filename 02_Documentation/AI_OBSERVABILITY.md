# CivicResolve AI Observability

## Existing integration retained
CivicResolve already contains a Langfuse REST ingestion client in `agentic.py`, a local `agent_trace` table, and the existing `audit` table. This update reuses those systems and does not add a second tracing provider.

## Configuration
The existing environment variables remain the provider configuration: `LANGFUSE_HOST`, `LANGFUSE_PUBLIC_KEY`, and `LANGFUSE_SECRET_KEY`. Keep the secret key private and set values in the backend `.env` file. If they are absent, CivicResolve uses its existing local trace records and the new supervisor-only read-only viewer.

## Trace links and privacy
The dashboard's View AI Trace action opens `/api/agent/observability/trace/{trace_id}` through the authenticated supervisor session. This is an authorized local URL, not a public unauthenticated share link. The endpoint returns operation metadata only; it deliberately omits raw span inputs/outputs because those may contain personal or sensitive case details. When Langfuse is configured, its provider trace URL is displayed as an external link but requires the viewer to have provider access. Public Langfuse sharing must be enabled and checked by an authorized project owner; this update does not claim that a public link has been generated.

## Existing trace coverage and limitations
The existing `Trace` class records spans for the core agent workflow and flushes them to Langfuse asynchronously with retries. Existing audit events remain intact. The local viewer displays recorded spans; it does not manufacture missing spans for every workflow substep. Completed span counts reflect the existing persisted agent spans. Failed audit-event counts are derived from existing audit actions containing FAIL or ERROR, so they are not a comprehensive execution-status ledger. No live Langfuse credentials were supplied, therefore no real provider trace URL or end-to-end live trace was verified.

## API
- `GET /api/agent/observability/summary` — supervisor-only counts and recent traces.
- `GET /api/agent/observability/trace/{trace_id}` — supervisor-only sanitized read-only trace.

## Expanded operation metadata (this update)
The existing trace writer now stores additive metadata columns (`actor`, `status`, `confidence`, `decision_summary`, `action_taken`, and `error`) through an in-place SQLite migration. Existing rows and the `audit` table are retained. The intake workflow now emits separate privacy-safe spans for complaint intake, language selection, classification, RAG retrieval, policy evaluation, department routing, duplicate detection, officer assignment, and human-review handoff when that branch is taken. Raw complaint text, citizen contact details, evidence URLs, and model input/output payloads are not sent as trace input/output fields by the trace writer.

## Trace URL semantics
The `trace_url` returned by the workflow is a relative URL to the supervisor-authenticated local viewer (`/api/agent/observability/trace/{trace_id}`). It is a real route, but it is **not an anonymous public share link**. Langfuse public sharing is not enabled or verified automatically by this application. Judges need an authorized supervisor session to open the local viewer. Do not label this URL as public.

## Environment variables
- `LANGFUSE_HOST` (default `https://cloud.langfuse.com`)
- `LANGFUSE_PUBLIC_KEY`
- `LANGFUSE_SECRET_KEY`

When credentials are missing, local tracing remains enabled and the dashboard reports a configuration warning. Set the credentials in the backend `.env` file only; never commit that file.

## Verification boundaries
Static Python compilation and frontend JavaScript syntax checks were run for this package. No live grievance submission, authenticated browser session, Langfuse ingestion, or judge-facing public link could be tested in this environment. Escalation and evidence-verification operations that occur in separate post-intake workflows are not yet guaranteed to appear as spans under the original intake trace; their existing audit records remain intact.
