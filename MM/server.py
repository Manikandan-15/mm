from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
import json
import threading
import time
from urllib.parse import urlparse

HOST = '127.0.0.1'
PORT = 8000
TRACKING_UPDATE_INTERVAL = 4.0

# ── Van GPS data ────────────────────────────────────────────────────────────
TRACKING_VANS = [
    {
        'id': 'Van 01', 'branch': 'Branch A', 'color': '#2a6049',
        'status': 'On route',
        'route': [[12.9716, 77.5946], [12.9583, 77.6471],
                  [12.9718, 77.6412], [12.9835, 77.6715]],
        'step': 0,
    },
    {
        'id': 'Van 02', 'branch': 'Branch B', 'color': '#1a4a7a',
        'status': 'On route',
        'route': [[12.9352, 77.6245], [12.9192, 77.6129],
                  [12.9081, 77.5266], [12.9231, 77.6206]],
        'step': 0,
    },
    {
        'id': 'Van 03', 'branch': 'Branch C', 'color': '#6b3fa0',
        'status': 'On route',
        'route': [[12.9911, 77.5968], [12.9788, 77.7152],
                  [12.9673, 77.7492], [12.9658, 77.6072]],
        'step': 0,
    },
]

# ── Billing event queue ─────────────────────────────────────────────────────
# The dashboard polls /api/billing/events to consume events in real time.
# Your billing software POSTs to /api/billing to push new delivery orders
# or status changes — the dashboard picks them up on the next poll (≤5s lag).
billing_lock = threading.Lock()
billing_events = []          # list of dicts, newest first
billing_event_seq = 0        # monotonic counter so client can detect gaps


def push_billing_event(event_type: str, payload: dict) -> dict:
    """Thread-safe helper to enqueue a billing event."""
    global billing_event_seq
    with billing_lock:
        billing_event_seq += 1
        event = {
            'seq':       billing_event_seq,
            'type':      event_type,   # 'new_delivery' | 'status_update'
            'payload':   payload,
            'timestamp': int(time.time()),
        }
        billing_events.insert(0, event)
        if len(billing_events) > 200:      # keep last 200 events
            billing_events.pop()
        return event


class TrackingHandler(SimpleHTTPRequestHandler):

    # ── CORS & JSON helpers ─────────────────────────────────────────────────
    def _cors(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')

    def _json(self, code: int, obj: dict):
        body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=UTF-8')
        self.send_header('Content-Length', len(body))
        self.send_header('Cache-Control', 'no-store, no-cache, must-revalidate')
        self._cors()
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self) -> dict:
        length = int(self.headers.get('Content-Length', 0))
        raw = self.rfile.read(length) if length else b''
        try:
            return json.loads(raw.decode('utf-8')) if raw else {}
        except json.JSONDecodeError:
            return None   # caller must return 400

    def log_message(self, fmt, *args):
        # Suppress the per-request stdout noise; comment out to see requests
        pass

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.end_headers()

    # ── GET routes ─────────────────────────────────────────────────────────
    def do_GET(self):
        path = urlparse(self.path).path

        # Van GPS tracking ───────────────────────────────────────────────────
        if path == '/api/tracking':
            self._json(200, {
                'vans': [
                    {
                        'id':     v['id'],
                        'branch': v['branch'],
                        'color':  v['color'],
                        'status': v['status'],
                        'coords': v['route'][v['step']],
                    }
                    for v in TRACKING_VANS
                ],
                'updated_at': int(time.time()),
            })
            return

        # Health / maintenance ───────────────────────────────────────────────
        if path == '/api/maintenance':
            self._json(200, {
                'status':    'ok',
                'message':   'Live tracking server is running',
                'van_count': len(TRACKING_VANS),
                'pending_billing_events': len(billing_events),
            })
            return

        # ────────────────────────────────────────────────────────────────────
        # REAL-TIME BILLING EVENTS — dashboard polls this every 5 seconds
        # Returns all events newer than ?since=<seq> (or all if omitted).
        # The dashboard updates metrics + branch cards the moment it sees
        # event type 'new_delivery' or 'status_update'.
        # ────────────────────────────────────────────────────────────────────
        if path == '/api/billing/events':
            from urllib.parse import parse_qs
            qs = parse_qs(urlparse(self.path).query)
            since = int(qs.get('since', ['0'])[0])
            with billing_lock:
                events = [e for e in billing_events if e['seq'] > since]
                latest_seq = billing_event_seq
            self._json(200, {
                'events':     events,
                'latest_seq': latest_seq,
                'count':      len(events),
            })
            return

        super().do_GET()

    # ── POST routes ────────────────────────────────────────────────────────
    def do_POST(self):
        path = urlparse(self.path).path

        # Van position updates ───────────────────────────────────────────────
        if path == '/api/tracking':
            payload = self._read_body()
            if payload is None:
                self._json(400, {'error': 'Invalid JSON'})
                return
            updated = []
            for item in payload.get('updates', []):
                van_id = item.get('id')
                for van in TRACKING_VANS:
                    if van['id'] == van_id:
                        if 'status' in item:
                            van['status'] = item['status']
                        if ('coords' in item
                                and isinstance(item['coords'], list)
                                and len(item['coords']) == 2):
                            van['route'][van['step']] = item['coords']
                        updated.append(van_id)
            self._json(200, {'status': 'updated', 'updated': updated})
            return

        # ────────────────────────────────────────────────────────────────────
        # BILLING WEBHOOK — your billing software sends orders here.
        #
        # POST /api/billing
        # Content-Type: application/json
        #
        # Two event types:
        #
        # 1) New delivery created:
        #    { "type": "new_delivery",
        #      "id": "D013",
        #      "branch": "Branch A",
        #      "name": "Ravi Kumar",
        #      "addr": "12 MG Road, Bengaluru",
        #      "item": "3-seater sofa",
        #      "time": "14:00–16:00",
        #      "priority": "high" }
        #
        # 2) Status changed:
        #    { "type": "status_update",
        #      "id": "D005",
        #      "status": "transit" }    # pending | scheduled | transit | delivered
        #
        # The dashboard polls /api/billing/events and reacts automatically.
        # ────────────────────────────────────────────────────────────────────
        if path == '/api/billing':
            payload = self._read_body()
            if payload is None:
                self._json(400, {'error': 'Invalid JSON'})
                return

            event_type = payload.get('type', '')
            allowed_types = {'new_delivery', 'status_update'}
            if event_type not in allowed_types:
                self._json(400, {
                    'error': f'Unknown type "{event_type}". '
                             f'Must be one of: {sorted(allowed_types)}'
                })
                return

            # Validate required fields per type
            if event_type == 'new_delivery':
                required = ['id', 'branch', 'name', 'addr', 'item']
                missing = [f for f in required if not payload.get(f)]
                if missing:
                    self._json(400, {'error': f'Missing fields: {missing}'})
                    return

            if event_type == 'status_update':
                if not payload.get('id') or not payload.get('status'):
                    self._json(400, {'error': 'Missing id or status'})
                    return
                valid_statuses = {'pending', 'scheduled', 'transit', 'delivered'}
                if payload['status'] not in valid_statuses:
                    self._json(400, {
                        'error': f'Invalid status. Must be one of: {sorted(valid_statuses)}'
                    })
                    return

            event = push_billing_event(event_type, payload)
            print(f'[BILLING] {event_type} seq={event["seq"]} → {payload.get("id","?")}')
            self._json(200, {
                'status': 'queued',
                'seq':    event['seq'],
                'type':   event_type,
            })
            return

        self.send_error(404, 'Endpoint not found')


# ── Background threads ──────────────────────────────────────────────────────
def tracking_loop():
    """Advance van positions along their route every 4 seconds."""
    while True:
        for van in TRACKING_VANS:
            van['step'] = (van['step'] + 1) % len(van['route'])
            van['status'] = (
                'Arriving soon'
                if van['step'] == len(van['route']) - 1
                else 'On route'
            )
        time.sleep(TRACKING_UPDATE_INTERVAL)


def run_server():
    server = ThreadingHTTPServer((HOST, PORT), TrackingHandler)
    print(f'╔══════════════════════════════════════════════╗')
    print(f'║  MM Furniture — Live Delivery Server         ║')
    print(f'║  http://{HOST}:{PORT}                        ║')
    print(f'╠══════════════════════════════════════════════╣')
    print(f'║  GET  /api/tracking           Van GPS        ║')
    print(f'║  GET  /api/maintenance        Health check   ║')
    print(f'║  GET  /api/billing/events     Dashboard poll ║')
    print(f'║  POST /api/billing            Billing hook   ║')
    print(f'╚══════════════════════════════════════════════╝')
    server.serve_forever()


if __name__ == '__main__':
    t = threading.Thread(target=tracking_loop, daemon=True)
    t.start()
    run_server()