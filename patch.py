from pathlib import Path
p=Path('/mnt/data/whatsapp_work/01_Source_Code/Backend/main.py')
s=p.read_text(encoding='utf-8')
s=s.replace('import sqlite3, json, re, os, uuid, secrets, hashlib, hmac, time, csv, urllib.request, urllib.parse, threading, logging, base64', 'import sqlite3, json, re, os, uuid, secrets, hashlib, hmac, time, csv, urllib.request, urllib.parse, threading, logging, base64\nimport whatsapp_notifications')
s=s.replace('phone TEXT NOT NULL UNIQUE, email_verified INTEGER DEFAULT 1, phone_verified INTEGER DEFAULT 0,\n            created_at TEXT NOT NULL)', 'phone TEXT NOT NULL UNIQUE, email_verified INTEGER DEFAULT 1, phone_verified INTEGER DEFAULT 0,\n            whatsapp_opt_in INTEGER NOT NULL DEFAULT 0, whatsapp_opt_out INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)')
s=s.replace('email TEXT NOT NULL, phone TEXT NOT NULL, full_name TEXT NOT NULL, created_at TEXT NOT NULL,\n            PRIMARY KEY(email,phone))', 'email TEXT NOT NULL, phone TEXT NOT NULL, full_name TEXT NOT NULL, whatsapp_opt_in INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,\n            PRIMARY KEY(email,phone))')
needle='''        c.execute("""CREATE TABLE IF NOT EXISTS notification_outbox(
            id INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT NOT NULL UNIQUE, grievance_id TEXT NOT NULL,
            citizen_id INTEGER NOT NULL, channel TEXT NOT NULL, recipient TEXT NOT NULL, recipient_name TEXT,
            subject TEXT NOT NULL, body TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 5,
            next_attempt_at REAL NOT NULL, last_error TEXT, created_at TEXT NOT NULL, sent_at TEXT,
            lease_until REAL, lease_token TEXT)""")'''
replacement=needle+'''
        citizen_columns = {r["name"] for r in c.execute("PRAGMA table_info(citizen_users)").fetchall()}
        if "whatsapp_opt_in" not in citizen_columns: c.execute("ALTER TABLE citizen_users ADD COLUMN whatsapp_opt_in INTEGER NOT NULL DEFAULT 0")
        if "whatsapp_opt_out" not in citizen_columns: c.execute("ALTER TABLE citizen_users ADD COLUMN whatsapp_opt_out INTEGER NOT NULL DEFAULT 0")
        pending_columns = {r["name"] for r in c.execute("PRAGMA table_info(citizen_pending_registration)").fetchall()}
        if "whatsapp_opt_in" not in pending_columns: c.execute("ALTER TABLE citizen_pending_registration ADD COLUMN whatsapp_opt_in INTEGER NOT NULL DEFAULT 0")
        c.execute("""CREATE TABLE IF NOT EXISTS whatsapp_notification_outbox(
            id INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT NOT NULL UNIQUE, grievance_id TEXT NOT NULL DEFAULT '',
            citizen_id INTEGER NOT NULL, recipient TEXT NOT NULL, body TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 5, next_attempt_at REAL NOT NULL,
            last_error TEXT, created_at TEXT NOT NULL, sent_at TEXT)""")'''
if needle not in s: raise SystemExit('schema needle missing')
s=s.replace(needle,replacement)
s=s.replace('''class CitizenRegisterStart(BaseModel):
    full_name: str = Field(min_length=2, max_length=100)
    email: str = Field(min_length=5, max_length=254)
    phone: str = Field(min_length=10, max_length=20)''','''class CitizenRegisterStart(BaseModel):
    full_name: str = Field(min_length=2, max_length=100)
    email: str = Field(min_length=5, max_length=254)
    phone: str = Field(min_length=10, max_length=20)
    whatsapp_opt_in: bool = False''')
# helper before email sender
marker='def _send_email(to_email, to_name, subject, text_body):'
helper='''def _queue_whatsapp_notification(citizen, grievance_id, event_key, body):
    """Queue WhatsApp independently; never affect the existing email delivery path."""
    if not citizen:
        return False
    citizen = dict(citizen)
    if not citizen.get("whatsapp_opt_in") or citizen.get("whatsapp_opt_out"):
        return False
    try:
        phone = whatsapp_notifications.normalize_phone(citizen.get("phone", ""))
    except ValueError:
        return False
    try:
        with db() as c:
            c.execute("INSERT OR IGNORE INTO whatsapp_notification_outbox(event_key,grievance_id,citizen_id,recipient,body,status,attempts,max_attempts,next_attempt_at,created_at) VALUES(?,?,?,?,?,'pending',0,5,?,?)",
                (str(event_key)[:250], str(grievance_id or ""), int(citizen.get("id", 0)), phone, str(body)[:1500], datetime.now(timezone.utc).timestamp(), datetime.now(timezone.utc).replace(tzinfo=None).isoformat()))
        return True
    except Exception as exc:
        logger.warning("Could not queue WhatsApp notification (%s)", type(exc).__name__)
        return False

'''
if marker not in s: raise SystemExit('email marker missing')
s=s.replace(marker,helper+marker)
# status helper queue after insertion into existing email outbox, before process
old='''    result = process_notification_outbox(limit=10)
    return ["email"] if result["sent"] else []'''
new='''    wa_status = "Your grievance has been successfully submitted." if status == "Submitted" else f"Your grievance {grievance_id} has been updated. New status: {status}. Please visit CivicResolve to view details."
    _queue_whatsapp_notification(citizen, grievance_id, f"{event_key}:whatsapp", f"{wa_status} Reference ID: {grievance_id}. Track your grievance through the official CivicResolve portal.")
    result = process_notification_outbox(limit=10)
    return ["email"] if result["sent"] else []'''
if old not in s: raise SystemExit('status ending missing')
s=s.replace(old,new,1)
# registration persistence
s=s.replace('INSERT OR REPLACE INTO citizen_pending_registration(email,phone,full_name,created_at) VALUES(?,?,?,?)",(email,phone,payload.full_name.strip(),datetime.now(timezone.utc).replace(tzinfo=None).isoformat())', 'INSERT OR REPLACE INTO citizen_pending_registration(email,phone,full_name,whatsapp_opt_in,created_at) VALUES(?,?,?,?,?)",(email,phone,payload.full_name.strip(),int(payload.whatsapp_opt_in),datetime.now(timezone.utc).replace(tzinfo=None).isoformat())')
s=s.replace('INSERT INTO citizen_users(full_name,email,phone,email_verified,phone_verified,created_at) VALUES(?,?,?,?,?,?)",(pending["full_name"],email,phone,1,0,datetime.now(timezone.utc).replace(tzinfo=None).isoformat())', 'INSERT INTO citizen_users(full_name,email,phone,email_verified,phone_verified,whatsapp_opt_in,created_at) VALUES(?,?,?,?,?,?,?)",(pending["full_name"],email,phone,1,0,int(pending["whatsapp_opt_in"]),datetime.now(timezone.utc).replace(tzinfo=None).isoformat())')
# department / SLA email event
needle='''                _send_email(citizen["email"],citizen["full_name"],f"Update to grievance {gid}",f"Your grievance {gid} has been updated.\\nDepartment: {new_department}\\nNew deadline: {new_due}\\nYour case ID and history remain unchanged.")'''
repl=needle+'''\n                citizen_notice = c.execute("SELECT * FROM citizen_users WHERE id=?", (link["citizen_id"],)).fetchone()
                _queue_whatsapp_notification(citizen_notice, gid, f"grievance-admin-update:{gid}:{new_department}:{new_due}", f"Your grievance {gid} has been updated. Department: {new_department}. Please visit CivicResolve for details.")'''
if needle not in s: raise SystemExit('assignment email missing')
s=s.replace(needle,repl)
# extra info email: fetch full citizen row instead of limited fields
s=s.replace('SELECT full_name,email FROM citizen_users WHERE id=?', 'SELECT * FROM citizen_users WHERE id=?')
needle='''    sent,delivery=_send_email(citizen["email"],citizen["full_name"],f"Extra information needed for {gid}",f"Your officer needs one more detail for grievance {gid}.\\n\\nQuestion: {payload.question}\\n\\nOpen this secure link to answer: {link_url}\\n\\nDo not share this link.")'''
repl=needle+'''\n    _queue_whatsapp_notification(citizen, gid, f"extra-info:{request_id}", f"Additional information is required for grievance {gid}. Please log in to CivicResolve to review the request.")'''
if needle not in s: raise SystemExit('extra email missing')
s=s.replace(needle,repl)
# reminder rows already include user fields; extend select and queue after email
s=s.replace('u.full_name,u.email FROM grievance_extra_requests', 'u.full_name,u.email,u.phone,u.whatsapp_opt_in,u.whatsapp_opt_out,u.id AS citizen_user_id FROM grievance_extra_requests')
needle='''            if row["email"]: sent,delivery=_send_email(row["email"],row["full_name"] or "Citizen",f"Reminder: information needed for {row['grievance_id']}",f"A reminder that your officer is waiting for your reply. Silence does not mean the issue is fixed.\\n\\nQuestion: {row['question']}\\n\\nReply securely here: {link_url}")'''
repl=needle+'''\n            _queue_whatsapp_notification({"id":row["citizen_user_id"],"phone":row["phone"],"whatsapp_opt_in":row["whatsapp_opt_in"],"whatsapp_opt_out":row["whatsapp_opt_out"]}, row["grievance_id"], f"extra-info-reminder:{row['id']}:{row['reminder_count']}", f"Reminder: additional information is required for grievance {row['grievance_id']}. Please log in to CivicResolve to review the request.")'''
if needle not in s: raise SystemExit('reminder email missing')
s=s.replace(needle,repl)
# worker startup background loop (idempotent single process)
startup='''\n_whatsapp_worker_started = False
@app.on_event("startup")
def start_whatsapp_outbox_worker():
    global _whatsapp_worker_started
    if _whatsapp_worker_started:
        return
    _whatsapp_worker_started = True
    def _worker():
        while True:
            try:
                whatsapp_notifications.process_outbox(DB, limit=20)
            except Exception as exc:
                logger.warning("WhatsApp outbox worker iteration failed (%s)", type(exc).__name__)
            time.sleep(20)
    threading.Thread(target=_worker, name="civicresolve-whatsapp-outbox", daemon=True).start()

'''
s += startup
p.write_text(s,encoding='utf-8')
