# Patch 98 – Recurring Complaint Detection & Hotspot Analytics

## Scope implemented
- Added a role-aware `/api/agent/recurrence/analytics` endpoint. Department officers receive only their department's records; supervisors receive cross-department analytics.
- Aggregates complaint records by department, category and normalized location. Same-day descriptions are clustered by similarity: similar reports are possible duplicates, while dissimilar reports remain separate incidents. A recurring hotspot must appear on at least two different calendar dates.
- Supports date-range, category, ward/locality and (Supervisor only) department filters.
- Returns monthly occurrence timeline, submission-time distribution, category totals, hotspot history, case IDs, GPS coordinates, possible root-cause hypotheses and preventive inspection recommendations.
- Added the Officer/Supervisor dashboard section with summary counters, timeline bars, submission-time bars, hotspot case table and interactive Leaflet/OpenStreetMap map for records with GPS coordinates.
- The dashboard uses the logged-in role scope automatically.

## Important interpretation
This is an analytics grouping heuristic, not proof that complaints describe the same physical incident or share a root cause. Same-day records are flagged as possible duplicate reports; independent incidents can still happen on the same day. Separate dates are counted as occurrence candidates. Root causes are advisory prompts for field verification, not diagnoses. Missing GPS coordinates do not prevent the case from appearing in the history table.

## API
`GET /api/agent/recurrence/analytics` (officer or supervisor session required)

## Validation
Run from `backend/`: `python -m py_compile agentic.py main.py` and `PYTHONPATH=. pytest -q tests`.
