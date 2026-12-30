# Grievance-wise Management additions

## Added in this patch
- Supervisor can change department and/or SLA for one existing grievance through `PATCH /api/staff/grievances/{gid}/manage`.
- SLA due date is recalculated from the original `created_at`, not the update date. The case ID and audit history remain.
- When department changes, the previous officer assignment is cleared so the case is not left with an officer from the old department.
- Supervisor or department-authorized officer can request extra information through `POST /api/staff/grievances/{gid}/extra-information`.
- A one-time tokenized link is emailed to the citizen through the existing Brevo integration. The citizen answer is saved against the same grievance and appended to its description/audit history.
- Staff can inspect request and change history using `GET /api/staff/grievances/{gid}/extra-information`.

## Environment configuration
Set `CIVICRESOLVE_PUBLIC_URL` to the public frontend base URL (for example, the deployed CivicResolve frontend URL) so email links open the website directly. Existing `BREVO_API_KEY` and `BREVO_SENDER_EMAIL` are required for actual email delivery. If Brevo is not configured, the API reports that delivery was not sent; it does not claim success.

## Important notes
- Extra-information links are unguessable bearer links. Treat them as private; anyone possessing the link can submit the answer.
- The update endpoint is per grievance and does not change the department-wide default SLA dataset.
- This patch provides the management workflow; test with a verified citizen-linked grievance and configured Brevo before a live demo.
