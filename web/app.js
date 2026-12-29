let activeTab = "overview";
let selectedBucket = null;

async function api(path, opts) {
  const res = await fetch(path, opts);
  if (res.status === 204) return null;
  const ct = res.headers.get("content-type") || "";
  if (ct.includes("application/json")) return res.json();
  return res.text();
}

function setTab(name) {
  activeTab = name;
  document.querySelectorAll(".tab").forEach((b) => b.classList.toggle("active", b.dataset.tab === name));
  document.querySelectorAll(".panel").forEach((p) => p.classList.toggle("active", p.id === `tab-${name}`));
  refreshActive();
}

async function refreshOverview() {
  const st = await api("/api/status");
  document.getElementById("meta-badge").textContent = `v${st.version} · ${st.ephemeral ? "ephemeral" : st.data_dir} · up ${st.uptime_secs}s`;
  document.getElementById("env-snippet").textContent = st.env_snippet;

  const cards = [
    { name: "S3 Object Store", val: `${st.services.s3.buckets} buckets`, sub: `:${st.services.s3.port} · ${st.services.s3.requests} reqs` },
    { name: "Redis KV & Queues", val: `${st.services.redis.keys} keys`, sub: `:${st.services.redis.port} · ${st.services.redis.commands} cmds` },
    { name: "SMTP Mail Catcher", val: `${st.services.smtp.emails} emails`, sub: `:${st.services.smtp.port} · ${st.services.smtp.messages_received} recv` },
    { name: "Cron Runner", val: `${st.services.cron.jobs} jobs`, sub: `${st.services.cron.runs} runs logged` },
  ];
  document.getElementById("service-cards").innerHTML = cards
    .map((c) => `<div class="card"><h2>${c.name}</h2><div class="metric">${c.val}</div><div class="muted">${c.sub}</div></div>`)
    .join("");
}

async function refreshS3() {
  const data = await api("/api/s3");
  const ul = document.getElementById("bucket-list");
  if (!selectedBucket && data.buckets.length > 0) selectedBucket = data.buckets[0].name;
  ul.innerHTML = data.buckets
    .map((b) => `<li class="${b.name === selectedBucket ? "selected" : ""}" data-b="${b.name}"><span>${b.name}</span><span class="muted">${b.object_count} obj</span></li>`)
    .join("");
  ul.querySelectorAll("li").forEach((li) => li.addEventListener("click", () => { selectedBucket = li.dataset.b; refreshS3(); }));

  if (!selectedBucket) {
    document.getElementById("s3-current-bucket").textContent = "No buckets yet";
    document.getElementById("object-rows").innerHTML = "";
    return;
  }
  document.getElementById("s3-current-bucket").textContent = `Bucket: ${selectedBucket}`;
  const objs = await api(`/api/s3/${encodeURIComponent(selectedBucket)}`);
  const tbody = document.getElementById("object-rows");
  tbody.innerHTML = (objs.objects || [])
    .map(
      (o) => `<tr><td>${o.key}</td><td>${o.size} B</td><td class="muted">${o.etag}</td><td><button class="btn-ghost" data-view="${o.key}">View</button> <button class="btn-danger" data-del="${o.key}">Del</button></td></tr>`,
    )
    .join("");
  tbody.querySelectorAll("[data-view]").forEach((btn) =>
    btn.addEventListener("click", async () => {
      const txt = await api(`/api/s3/${encodeURIComponent(selectedBucket)}/${btn.dataset.view}`);
      const pre = document.getElementById("s3-preview");
      pre.textContent = typeof txt === "string" ? txt : JSON.stringify(txt, null, 2);
      pre.classList.remove("hidden");
    }),
  );
  tbody.querySelectorAll("[data-del]").forEach((btn) =>
    btn.addEventListener("click", async () => {
      await api(`/api/s3/${encodeURIComponent(selectedBucket)}/${btn.dataset.del}`, { method: "DELETE" });
      refreshS3();
    }),
  );
}

async function refreshRedis() {
  const pat = document.getElementById("redis-filter").value || "*";
  const data = await api(`/api/redis?pattern=${encodeURIComponent(pat)}`);
  const tbody = document.getElementById("redis-rows");
  tbody.innerHTML = (data.keys || [])
    .map(
      (k) => `<tr><td>${k.key}</td><td class="muted">${k.kind}</td><td class="muted">${k.ttl === -1 ? "∞" : `${k.ttl}s`}</td><td>${k.preview}</td><td><button class="btn-danger" data-rk="${k.key}">Del</button></td></tr>`,
    )
    .join("");
  tbody.querySelectorAll("[data-rk]").forEach((btn) =>
    btn.addEventListener("click", async () => {
      await api(`/api/redis/${encodeURIComponent(btn.dataset.rk)}`, { method: "DELETE" });
      refreshRedis();
    }),
  );
}

async function refreshMail() {
  const data = await api("/api/mail");
  const ul = document.getElementById("mail-list");
  ul.innerHTML = (data.emails || [])
    .map((m) => `<li data-mid="${m.id}"><span><strong>${m.subject}</strong><br/><span class="muted">${m.from} -> ${m.to}</span></span></li>`)
    .join("");
  ul.querySelectorAll("li").forEach((li) =>
    li.addEventListener("click", async () => {
      const m = await api(`/api/mail/${encodeURIComponent(li.dataset.mid)}`);
      document.getElementById("mail-subject").textContent = m.subject;
      document.getElementById("mail-meta").textContent = `From: ${m.from} | To: ${m.to} | Date: ${m.date}`;
      document.getElementById("mail-body").textContent = m.text_body || m.html_body || m.raw;
    }),
  );
}

async function refreshCron() {
  const data = await api("/api/cron");
  const jBody = document.getElementById("cron-jobs-rows");
  jBody.innerHTML = (data.jobs || [])
    .map(
      (j) => `<tr><td>${j.name}</td><td class="muted">${j.schedule}</td><td class="muted">${j.url || j.command || "-"}</td><td><button class="btn" data-run="${j.name}">Run Now</button></td></tr>`,
    )
    .join("");
  jBody.querySelectorAll("[data-run]").forEach((btn) =>
    btn.addEventListener("click", async () => {
      await api(`/api/cron/${encodeURIComponent(btn.dataset.run)}/trigger`, { method: "POST" });
      refreshCron();
    }),
  );
  const lBody = document.getElementById("cron-logs-rows");
  lBody.innerHTML = (data.logs || [])
    .map((l) => `<tr><td>${l.job_name}</td><td class="muted">${l.trigger}</td><td>${l.status}</td><td class="muted">${l.latency_ms}ms</td><td class="muted">${l.output_snippet}</td></tr>`)
    .join("");
}

function refreshActive() {
  if (activeTab === "overview") refreshOverview();
  else if (activeTab === "s3") refreshS3();
  else if (activeTab === "redis") refreshRedis();
  else if (activeTab === "mail") refreshMail();
  else if (activeTab === "cron") refreshCron();
}

document.querySelectorAll(".tab").forEach((b) => b.addEventListener("click", () => setTab(b.dataset.tab)));
document.getElementById("refresh-btn").addEventListener("click", refreshActive);
document.getElementById("copy-env-btn").addEventListener("click", () => navigator.clipboard.writeText(document.getElementById("env-snippet").textContent));
document.getElementById("create-bucket-btn").addEventListener("click", async () => {
  const name = document.getElementById("new-bucket-name").value.trim();
  if (!name) return;
  await api(`/api/s3/buckets/${encodeURIComponent(name)}`, { method: "POST" });
  selectedBucket = name;
  document.getElementById("new-bucket-name").value = "";
  refreshS3();
});
document.getElementById("upload-obj-btn").addEventListener("click", async () => {
  if (!selectedBucket) return;
  const key = document.getElementById("upload-key").value.trim();
  const body = document.getElementById("upload-body").value;
  if (!key) return;
  await api(`/api/s3/${encodeURIComponent(selectedBucket)}/${key}`, { method: "PUT", body });
  refreshS3();
});
document.getElementById("redis-exec-btn").addEventListener("click", async () => {
  const command = document.getElementById("redis-cmd").value.trim();
  if (!command) return;
  const out = await api("/api/redis/exec", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ command }),
  });
  const pre = document.getElementById("redis-output");
  pre.textContent = JSON.stringify(out.result, null, 2);
  pre.classList.remove("hidden");
  refreshRedis();
});
document.getElementById("redis-filter").addEventListener("change", refreshRedis);
document.getElementById("clear-mail-btn").addEventListener("click", async () => {
  await api("/api/mail", { method: "DELETE" });
  refreshMail();
});

refreshOverview();
