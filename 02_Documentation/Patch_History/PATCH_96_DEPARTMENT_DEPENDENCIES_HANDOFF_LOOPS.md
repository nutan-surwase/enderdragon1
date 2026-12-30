# Patch 96 — Department Dependencies & Hand-off Loops

## Included
- Linked tasks are stored against a single grievance ID, with title, department, owner, deadline, status and an optional prerequisite task.
- A task with a prerequisite starts as `Blocked`; completing its prerequisite makes it `Pending` and ready to start.
- Each grievance has an independent task list and transfer history.
- Transfers are supervisor-only. A reverse A → B → A hand-off is detected, further transfers for that task are stopped, and responsibility is flagged for the existing `Supervisor` to handle through human intervention.
- The main grievance is marked Resolved only when every linked task is Completed and the grievance is neither sensitive nor disputed.
- Existing per-grievance department and SLA changes remain supervisor-only in both UI and backend. Officers receive HTTP 403 if they call that endpoint.
- Existing officer extra-information requests remain available through the staff API; department/SLA changes are not exposed to officers.

## API
- `GET /api/staff/grievances/{gid}/tasks`
- `POST /api/staff/grievances/{gid}/tasks` (supervisor only)
- `PATCH /api/staff/grievances/{gid}/tasks/{task_id}` (staff task status; supervisor may also change owner)
- `POST /api/staff/grievances/{gid}/tasks/{task_id}/transfer` (supervisor only)
- Existing `PATCH /api/staff/grievances/{gid}/manage` remains supervisor-only.

## Demo
1. Create one grievance and add a Water Supply pipe-repair task.
2. Add a Road repair task with the pipe task ID as its prerequisite. It appears Blocked.
3. Add an Electricity streetlight-inspection task with no prerequisite. It can start immediately.
4. Mark pipe repair Completed; Road repair becomes Pending.
5. Transfer a task A → B, then attempt B → A. The second transfer is stopped, history records the loop, and Supervisor human intervention is required.

## Validation performed
- Python source compiles with `py_compile`.
- Frontend JavaScript passes `node --check`.
- Runtime integration and email delivery still require testing in the deployed environment.
