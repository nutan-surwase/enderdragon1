# Patch 97 — Field Evidence and Citizen Repair Feedback

## Officer grievance actions
Each grievance row has three primary actions: **View · Before photo**, **Approve · After photo**, and **Trace**. View uploads the pre-repair image; Approve uploads the post-repair image. Upload accepts JPEG/PNG/WebP up to 5 MB. Browser geolocation is requested at upload time; if permission is denied or unavailable, the image is still stored and GPS is marked unavailable. Capture timestamp is recorded from the browser as submitted metadata and is not treated as independently verified camera time.

## Shared evidence and feedback
- Evidence is scoped to its grievance and stored in the backend database.
- Citizen can open **Repair photos / Feedback** in My Grievances and see both images plus available GPS and upload-time information.
- Citizen can submit **I am satisfied** or **I am not satisfied**, with an optional comment.
- Staff evidence view returns the citizen's latest response so both the officer and supervisor can see it.
- Feedback is recorded in the grievance audit log.

## API
- `POST /api/staff/grievances/{gid}/field-evidence/before`
- `POST /api/staff/grievances/{gid}/field-evidence/after`
- `GET /api/staff/grievances/{gid}/field-evidence`
- `GET /api/citizen/my-grievances/{gid}/field-evidence`
- `POST /api/citizen/my-grievances/{gid}/field-feedback`

Uploads use multipart form fields `photo`, `latitude`, `longitude`, `accuracy`, and `captured_at`. Citizen routes enforce ownership; staff routes enforce existing department/taluka access. This feature records evidence and feedback; it does not claim that an image proves a repair occurred or independently authenticate image metadata.

## Validation performed
- Python syntax compilation: passed.
- Frontend JavaScript syntax check: passed.
- Full browser, GPS-permission, email-delivery and production integration tests: not run.

## Patch 100 — Anti-spoofing review additions
- Uploads now store SHA-256 and a perceptual average-hash fingerprint. Exact matches and likely cropped/resized near-matches are surfaced for human comparison.
- The staff review checks before/after similarity, available GPS against complaint GPS, and missing capture time/GPS. Missing metadata is marked uncertain, not proof of misconduct.
- When Gemini is configured, the review compares the original complaint with before/after photos and returns visible changes, possible mismatch and uncertainty. This is advisory only; it cannot certify that a repair occurred.
- Active V3/V4 policy categories using `evidence_mode=before_after` require both evidence types before resolution.
