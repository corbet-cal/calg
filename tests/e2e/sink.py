"""A local SMTP sink: stores every message it receives under the directory given as argument and relays nothing.
Our test server routes every non-local recipient here, so a file in the directory is a mail that would have left."""
import asyncio, os, sys, threading, time
from aiosmtpd.controller import Controller

out = sys.argv[1]
os.makedirs(out, exist_ok=True)
n = [0]


class Handler:
    async def handle_DATA(self, server, session, envelope):
        n[0] += 1
        with open(os.path.join(out, f"{n[0]:03d}.eml"), "wb") as f:
            f.write(envelope.original_content)
        with open(os.path.join(out, "log"), "a") as f:
            f.write(f"{time.strftime('%H:%M:%S')} {n[0]:03d} FROM:{envelope.mail_from} TO:{','.join(envelope.rcpt_tos)}\n")
        return "250 captured"


c = Controller(Handler(), hostname="127.0.0.1", port=2525)
c.start()
print("sink up", flush=True)
threading.Event().wait()
