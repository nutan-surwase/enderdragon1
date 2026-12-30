# CivicResolve Twilio WhatsApp integration

## Configuration

Copy `01_Source_Code/Backend/.env.example` to `01_Source_Code/Backend/.env` and set these values locally:

```env
TWILIO_ACCOUNT_SID=your_account_sid
TWILIO_API_KEY_SID=your_restricted_api_key_sid
TWILIO_API_KEY_SECRET=your_api_key_secret
TWILIO_WHATSAPP_FROM=whatsapp:+17372508034
TWILIO_WHATSAPP_ENABLED=true
```

Never commit `.env`, API secrets, or live credentials. Use a restricted Twilio API key with only the permissions required to create messages. For Sandbox testing, each receiving phone must first join the active Twilio WhatsApp Sandbox. Production sending requires an approved WhatsApp sender and compliance with WhatsApp's opt-in and template rules; outside the customer-service window, approved templates may be required.

## Consent

The citizen registration form contains an unchecked optional WhatsApp opt-in. Existing accounts and users who do not select it remain opted out. Email notification delivery is not controlled by this setting. The backend also exposes `POST /api/citizen/whatsapp-consent` with `{"opt_in": false}` to opt out and `true` to opt in while authenticated as a citizen.

## Database migration

No destructive migration is required. `main.py` adds `whatsapp_opt_in` and `whatsapp_opt_out` columns with default opt-out values and creates `whatsapp_notification_outbox` during the normal `init_db()` startup migration. Back up the database before deploying as standard practice.

## Delivery behavior

Existing email calls remain in place. Eligible WhatsApp notifications are added to a separate durable outbox with unique event keys and retry backoff. A background worker processes the outbox. WhatsApp delivery is skipped unless the citizen has explicitly opted in and has a valid phone number. WhatsApp content contains only a reference and a prompt to use the secure portal; confidential grievance descriptions, answers, OTPs, and private document links are not sent.

## Events covered by the current source notification flow

- Grievance submission and status updates routed through `_send_status_notification`.
- Supervisor grievance department / deadline update email.
- Staff request for additional information.
- Silent-citizen follow-up reminder.
- Agentic live-policy additional-information request.

Email OTP verification remains email-only; it is an authentication secret and is intentionally not copied to WhatsApp.

## Operational notes and limitations

- Twilio Sandbox delivery was not live-tested in this build because no account credentials or recipient opt-in were supplied (and secrets must not be shared in chat).
- Twilio REST API uses the restricted API key SID/secret for HTTP Basic authentication and the Account SID in the Messages endpoint.
- The outbox worker is an in-process daemon. For multi-instance production deployment, move delivery to a single dedicated worker or shared queue to avoid duplicate processing across app instances. Current unique event keys prevent duplicate enqueueing but do not provide a distributed lease across multiple server processes.
- WhatsApp message delivery status is persisted as pending/retry/sent/failed in `whatsapp_notification_outbox`; provider message SID/webhook callbacks are not yet persisted.
- Existing email delivery and its retry behavior were not replaced.
