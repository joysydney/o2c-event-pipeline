EXECUTIVE_DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>O2C Executive Control Tower</title>
  <style>
    :root {
      --bg: #0f172a;
      --card: #1e293b;
      --border: #334155;
      --text: #f8fafc;
      --muted: #94a3b8;
      --green: #10b981;
      --red: #ef4444;
      --amber: #f59e0b;
      --blue: #3b82f6;
    }
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { margin: 0; background: var(--bg); color: var(--text); padding: 24px; }
    .container { max-width: 1200px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 16px; margin-bottom: 24px; border-bottom: 1px solid var(--border); padding-bottom: 16px; }
    h1 { margin: 0; font-size: 1.5rem; }
    .subtitle { color: var(--muted); font-size: 0.9rem; margin-top: 4px; }
    .actions { display: flex; gap: 10px; flex-wrap: wrap; }
    button { border: none; padding: 10px 14px; border-radius: 6px; font-weight: 600; cursor: pointer; font-size: 0.85rem; transition: opacity 0.15s; }
    button:hover { opacity: 0.9; }
    .btn-primary { background: var(--blue); color: white; }
    .btn-warn { background: var(--amber); color: #0f172a; }
    .btn-danger { background: var(--red); color: white; }
    .kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 28px; }
    .kpi-card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 18px; }
    .kpi-label { color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.05em; }
    .kpi-value { font-size: 1.8rem; font-weight: 700; margin: 8px 0 4px; }
    .kpi-sub { font-size: 0.8rem; color: var(--muted); }
    .section { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 20px; margin-bottom: 24px; overflow-x: auto; }
    .section h2 { margin: 0 0 14px; font-size: 1.1rem; }
    table { width: 100%; border-collapse: collapse; text-align: left; font-size: 0.9rem; }
    th, td { padding: 10px 12px; border-bottom: 1px solid var(--border); }
    th { color: var(--muted); font-weight: 600; font-size: 0.8rem; text-transform: uppercase; }
    .badge { padding: 4px 8px; border-radius: 999px; font-size: 0.75rem; font-weight: 700; }
    .badge-INVOICED { background: rgba(16, 185, 129, 0.2); color: var(--green); }
    .badge-RECONCILIATION_HOLD { background: rgba(239, 68, 68, 0.2); color: var(--red); }
    .badge-RECEIVED, .badge-SHIPPED, .badge-DELIVERED { background: rgba(59, 130, 246, 0.2); color: var(--blue); }
    .toast { position: fixed; bottom: 20px; right: 20px; background: #334155; color: white; padding: 12px 18px; border-radius: 8px; display: none; box-shadow: 0 10px 25px rgba(0,0,0,0.4); }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>Order-to-Cash (O2C) Executive Control Tower</h1>
        <div class="subtitle">Real-Time ERP &bull; WMS &bull; 3PL Carrier 3-Way Reconciliation &amp; Cash Automation</div>
      </div>
      <div class="actions">
        <button class="btn-primary" onclick="simulateOrder('CUST')">+ Simulate Clean Order</button>
        <button class="btn-warn" onclick="simulateOrder('SHORT')">+ Simulate Warehouse Short-Pick</button>
        <button class="btn-danger" onclick="simulateOrder('DAMAGE')">+ Simulate Carrier Loss</button>
      </div>
    </header>

    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Cash Unlocked (Invoiced)</div>
        <div class="kpi-value" id="kpi-invoiced" style="color: var(--green);">$0.00</div>
        <div class="kpi-sub" id="kpi-invoiced-count">0 orders auto-billed</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Disputed Revenue Protected</div>
        <div class="kpi-value" id="kpi-held" style="color: var(--red);">$0.00</div>
        <div class="kpi-sub" id="kpi-held-count">0 orders frozen on hold</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">OTIF Fulfillment Rate</div>
        <div class="kpi-value" id="kpi-otif">0.0%</div>
        <div class="kpi-sub">On-Time In-Full 3-way match</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Avg O2C Cycle Time</div>
        <div class="kpi-value" id="kpi-cycle">0.00s</div>
        <div class="kpi-sub" id="kpi-outbox">Outbox pending: 0</div>
      </div>
    </div>

    <div class="section">
      <h2>Active Reconciliation Exceptions (Billing Frozen)</h2>
      <table>
        <thead>
          <tr>
            <th>Order Ref</th>
            <th>Customer</th>
            <th>SKU</th>
            <th>Discrepancy Type</th>
            <th>ERP Ordered</th>
            <th>WMS Picked</th>
            <th>3PL Delivered</th>
          </tr>
        </thead>
        <tbody id="exceptions-body"></tbody>
      </table>
    </div>

    <div class="section">
      <h2>Recent Order-to-Cash Ledger</h2>
      <table>
        <thead>
          <tr>
            <th>Order Ref</th>
            <th>Customer</th>
            <th>Order Value</th>
            <th>Pipeline Status</th>
            <th>Invoice #</th>
            <th>Created (UTC)</th>
          </tr>
        </thead>
        <tbody id="orders-body"></tbody>
      </table>
    </div>
  </div>

  <div class="toast" id="toast"></div>

  <script>
    function showToast(msg) {
      const el = document.getElementById('toast');
      el.textContent = msg;
      el.style.display = 'block';
      setTimeout(() => { el.style.display = 'none'; }, 3500);
    }

    async function simulateOrder(prefix) {
      const rand = Math.floor(1000 + Math.random() * 9000);
      const ref = `SO-DEMO-${rand}`;
      const payload = {
        external_order_ref: ref,
        customer_id: `${prefix}-${rand}`,
        currency: "USD",
        lines: [
          { line_number: 1, sku: "SKU-TURBINE-01", ordered_qty: 4, unit_price: "125.00" }
        ]
      };
      const res = await fetch('/api/v1/orders', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': `demo-${ref}-${Date.now()}`
        },
        body: JSON.stringify(payload)
      });
      if (res.ok) {
        showToast(`Submitted ${ref} (${prefix}) — reconciling across WMS & 3PL...`);
        setTimeout(refreshDashboard, 1500);
        setTimeout(refreshDashboard, 3500);
      }
    }

    async function refreshDashboard() {
      const [kpiRes, ordersRes, excRes] = await Promise.all([
        fetch('/api/v1/kpis/summary'),
        fetch('/api/v1/orders?limit=15'),
        fetch('/api/v1/exceptions?limit=15')
      ]);
      const kpis = await kpiRes.json();
      const orders = await ordersRes.json();
      const exceptions = await excRes.json();

      document.getElementById('kpi-invoiced').textContent = `$${Number(kpis.total_invoiced_revenue).toFixed(2)}`;
      document.getElementById('kpi-invoiced-count').textContent = `${kpis.invoiced_orders} orders auto-billed`;
      document.getElementById('kpi-held').textContent = `$${Number(kpis.revenue_on_hold).toFixed(2)}`;
      document.getElementById('kpi-held-count').textContent = `${kpis.held_orders} orders frozen on hold`;
      document.getElementById('kpi-otif').textContent = `${Number(kpis.otif_rate_pct).toFixed(1)}%`;
      document.getElementById('kpi-cycle').textContent = `${Number(kpis.avg_o2c_cycle_seconds).toFixed(2)}s`;
      document.getElementById('kpi-outbox').textContent = `Outbox backlog: ${kpis.outbox_pending_count}`;

      const excBody = document.getElementById('exceptions-body');
      excBody.innerHTML = exceptions.length === 0
        ? '<tr><td colspan="7" style="color:var(--muted)">No active reconciliation exceptions.</td></tr>'
        : exceptions.map(e => `
          <tr>
            <td><strong>${e.external_order_ref}</strong></td>
            <td>${e.customer_id}</td>
            <td>${e.sku}</td>
            <td><span class="badge badge-RECONCILIATION_HOLD">${e.exception_type}</span></td>
            <td>${e.ordered_qty}</td>
            <td>${e.wms_picked_qty}</td>
            <td>${e.carrier_delivered_qty}</td>
          </tr>
        `).join('');

      const ordBody = document.getElementById('orders-body');
      ordBody.innerHTML = orders.map(o => `
        <tr>
          <td><strong>${o.external_order_ref}</strong></td>
          <td>${o.customer_id}</td>
          <td>$${Number(o.total_amount).toFixed(2)}</td>
          <td><span class="badge badge-${o.status}">${o.status}</span></td>
          <td>${o.invoice_number || '—'}</td>
          <td style="color:var(--muted)">${new Date(o.created_at).toISOString().replace('T', ' ').slice(0, 19)}</td>
        </tr>
      `).join('');
    }

    refreshDashboard();
    setInterval(refreshDashboard, 4000);
  </script>
</body>
</html>
"""
