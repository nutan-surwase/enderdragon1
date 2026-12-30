# Patch 99 — Two-level dispute reopening and SLA escalation

## Policy
- The existing Duty Officer → Supervisor hierarchy is retained.
- No Senior Officer role, account, or third escalation tier is introduced.
- A citizen dispute reopens the same grievance ID and immediately assigns the review to the existing Supervisor.
- A missed Duty Officer SLA escalates to the Supervisor once.
- A missed Supervisor follow-up deadline flags the same grievance for Human Intervention. It is not auto-closed or auto-resolved.

## History and idempotency
- `grievance_escalation_state` stores the current level, owner, follow-up deadline, original deadline and original creation time.
- `grievance_escalation_events` stores each escalation with a unique event key, reason, owner and deadline.
- Existing grievance records, evidence, original creation timestamp and original `due_at` are retained. Escalation deadlines are stored separately.
- Unique event keys prevent the same dispute/SLA trigger from processing twice.
- Existing audit records continue to show dispute, escalation and human-intervention actions.

## API
- `GET /api/agent/grievances/{gid}/escalation-timeline` — staff timeline; Department Officers are restricted to their department, Supervisors can view across departments.
- `POST /api/agent/sla/scan` — runs SLA assessment and the two-level escalation deadline processor.
- `POST /api/agent/demo/escalation-deadline/{gid}` — supervisor-only demo helper that advances the supervisor deadline past due and runs the normal processor.
- Citizen dispute remains available through `POST /api/grievances/{gid}/dispute` and the existing agent dispute route.

## Configuration
- Before V2 is active, `SUPERVISOR_ESCALATION_DEADLINE_DAYS` defaults to 2 days. After V2/V3/V4 activation, the first value in the active category's `escalation_hours` sets the Supervisor deadline. The second senior-officer value is intentionally ignored.
- Existing `DEMO_SUPERVISOR_ID` / `CIVICRESOLVE_SUPERVISOR_EMAIL` values are used as the supervisor owner identifier where available.

## Demo
1. Resolve a demo complaint, then dispute it from the Citizen Dashboard.
2. Sign in as Supervisor and inspect the escalation timeline for the same case ID.
3. Use the demo deadline endpoint to simulate the Supervisor deadline being missed.
4. Run/check the timeline again; the case should be flagged `human_intervention` under the same ID.

## Validation
- Python syntax compilation passed for `backend/main.py` and `backend/agentic.py`.
- End-to-end browser and production database validation still needs to be performed in the target deployment.

## Test note
- Syntax compilation passed.
- Patch 100 regression tests were run in chunks: 300 passed and 2 skipped. Deployed-browser and production integration validation remain outstanding.
