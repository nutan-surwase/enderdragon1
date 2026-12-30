# Patch 100 — HackFusion 4.0 extension integration and policy dataset

## Inputs audited
- `Extensions 1.pdf`: all seven official HackFusion extensions.
- `HackFusion_Policy_Updates.zip`: synthetic Nanded V2, V3 and V4 policy snapshots, four intentionally invalid V3 master-sheet fixtures, and separate 8,000-row evaluation corpora per version.
- `CivicResolve_Patch99_Two_Level_Escalation.zip`: the actual project baseline used for this integration.
- `CivicResolve_Patch98_Offline_Sync.zip`: compared for offline-only additions; its offline queue was merged carefully without reverting Patch 99 escalation logic.

The policy data is fictional/synthetic demo data. It is not an official government directory or real contact list. `policy_cases.csv` is test data and is never imported as citizen grievances or RAG history.

## Extension-by-extension status

### 01 — Live policy and schema changes
- Added `backend/policy_updates.py` and copied V2/V3/V4 snapshots under `backend/data/policy_versions/`.
- Added supervisor-only policy status, validation, ordered activation and invalid-fixture test endpoints under `/api/agent/policy/*`.
- Updates must be activated V1 → V2 → V3 → V4. Invalid versions are rejected before activation; the previous active version remains. Reapplying the active version is idempotent.
- Active category master, department directory and local rules reload at runtime. Local rule matches override department and SLA; `require_review=True` adds human review and cannot remove category-level safeguards.
- New submissions use the active required-field schema. Text, integer, boolean and enum answers are validated on the server. V4's narrower `affected_sites` range is enforced from its field definition.
- Open cases are recalculated from their original submission timestamp, not activation time. Case IDs, evidence and existing audit history remain. Cases whose category disappears from a new policy are retained and flagged for Supervisor review.
- Missing fields for existing verified citizens are requested through the existing secure extra-information flow. Unlinked/demo cases remain flagged for manual follow-up.
- V4 `escalation_hours` is read for the Supervisor timer only. The second senior-officer timer is intentionally not activated because this project keeps its existing Duty Officer → Supervisor → Human Intervention structure; no Senior Officer role is created.

### 02 — Adversarial inputs and prompt injection
- Complaint text and retrieved case text remain untrusted data in AI prompts.
- Tool calls are allowlisted and re-authorized against the authenticated session; complaint text cannot grant administrator or staff permissions.
- Protected case trace reasoning is redacted in the staff trace response when the active category or grievance requires identity protection.

### 03 — Department dependencies and hand-off loops
- Linked tasks remain under one grievance ID with owner, deadline, status and dependency.
- Blocked tasks become available when their prerequisite is completed. The main grievance remains open after task completion until an officer records the resolution; required evidence and human-review safeguards still apply.
- A reverse A → B → A transfer stops; the task is flagged for the existing Supervisor's human intervention. The legacy database column name is retained only for migration compatibility; active code writes `human_review_owner=Supervisor`. No Senior Officer account or role is added.
- The main grievance cannot be resolved while linked tasks remain incomplete.

### 04 — Field verification and anti-spoofing
- Before/after evidence stores SHA-256 and an image average-hash fingerprint, plus available GPS and submitted capture time.
- Review flags exact reuse, some cropped/resized near-matches, identical/similar before-after photos, missing GPS/time and GPS more than 500 m from the complaint coordinates.
- When Gemini is configured, the staff review can compare before/after photos against the original complaint and report visible changes, possible mismatch and uncertainty. This is advisory only.
- Missing metadata or a similarity match is not treated as proof of cheating. Doubtful evidence is marked for human review.
- V3/V4 `evidence_mode=before_after` requires both photos before a case can be resolved. `officer_note` uses the existing mandatory human resolution note.

### 05 — Silent citizens and poor connectivity
- Added IndexedDB draft storage and a cached app shell via `frontend/offline.js` and `frontend/service-worker.js`.
- Unconfirmed offline drafts must be resumed and reviewed by the citizen; they are not silently submitted. Confirmed requests retry after reconnect/login using the same idempotency key so a lost response does not create a second grievance.
- Unanswered extra-information requests are scanned by the background worker after 48 hours. A reminder is sent through configured email and/or in-app notification. Silence is never interpreted as consent or resolution. High/Critical cases are moved to Human Review.

### 06 — Recurring hotspots and possible root causes
- Recurrence analytics now clusters same-day reports by description similarity within the same department/category/location. Similar reports are counted as possible duplicates; dissimilar reports remain separate incidents.
- A recurring hotspot must appear on at least two different calendar days; multiple separate reports on one day alone do not establish recurrence.
- Added date range, category, ward/locality and Supervisor department filters. Department Officers remain restricted to their own department.
- Existing month-wise timeline, time-of-day distribution, case IDs, dates, GPS map and advisory root-cause suggestions remain. Root causes are hypotheses for officer inspection, not confirmed diagnoses.

### 07 — Reopening and missed deadlines
- Same grievance ID is reopened on citizen dispute and escalated to the existing Supervisor. A missed Duty Officer SLA also escalates to Supervisor.
- A missed Supervisor deadline flags Human Intervention. Unique trigger keys prevent duplicate processing; original age, evidence, deadline and reasons remain in the timeline.
- Added a staff escalation-history panel and Supervisor-only simulated missed-deadline action.
- No Senior Officer role or third escalation tier is created, per the project decision.

## Important limitations / setup
- The policy dataset's contacts and departments are synthetic. Replace them with verified official values before any real deployment.
- Email reminders require configured Brevo credentials and a valid `CIVICRESOLVE_PUBLIC_URL`; without email, the system still records an in-app notification.
- Gemini visual comparison requires `GEMINI_API_KEY`. Metadata checks and human review remain available without it.
- Perceptual average-hash matching is a similarity hint and can produce false positives; it is not a forensic authenticity check.
- Offline storage is browser-local IndexedDB. Clearing browser site data or changing devices can remove unsynced drafts. The UI explicitly distinguishes local drafts from official grievance IDs.
- The V4 second escalation-hours value is intentionally unused because there is no Senior Officer role in this project.

## Validation performed
- Python syntax compilation: passed.
- JavaScript syntax checks (`app.js`, `offline.js`, `service-worker.js`): passed.
- Policy snapshots V2/V3/V4 validation: passed; counts 28 departments, 40/50/60 categories, 160/200/240 local rules and 8,000 test rows per version.
- All four invalid V3 fixtures were rejected with the expected reason (duplicate ID, unknown department, unknown field, unsafe protected auto-closure).
- Regression suites were run in separate chunks across the repository test modules. The policy/auth/workflow/delivery/escalation/recurrence/central-agent and data/DB groups passed; two PostgreSQL integration tests were skipped by their test configuration. Demo login credentials used for the relevant chunks were temporary test-only environment values; no production credentials were added.
- Full deployed-browser, real GPS, Brevo, Gemini vision and production database verification remain to be performed.
