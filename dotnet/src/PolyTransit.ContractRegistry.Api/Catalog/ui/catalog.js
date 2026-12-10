// PolyTransit contract catalog (PT-403, docs/catalog.md). A read-only client of the registry's JSON API: it holds no data of its own, so every
// request is authorized by the token the user supplies. Everything from the registry is untrusted text and is only ever shown with
// textContent (never parsed as HTML, no inline handlers; the page's Content-Security-Policy forbids them anyway).
(function (root) {
  "use strict";

  // ---- pure functions (tested with node: dotnet/tests/.../catalog.test.mjs) -------------------------------------------------------------

  function compareVersions(a, b) {
    const big = (v) => { try { return BigInt(v); } catch { return 0n; } };   // components have no size limit (as on the server)
    const x = a.split(".").map(big), y = b.split(".").map(big);
    for (let i = 0; i < Math.max(x.length, y.length); i++) {
      const p = x[i] ?? 0n, q = y[i] ?? 0n;
      if (p !== q) return p < q ? -1 : 1;
    }
    return 0;
  }

  /** [{name, versions:[contract...]}] sorted by name, versions oldest first. */
  function groupContracts(contracts) {
    const byName = new Map();
    for (const c of contracts) {
      if (!byName.has(c.name)) byName.set(c.name, []);
      byName.get(c.name).push(c);
    }
    return [...byName.entries()]
      .sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0))
      .map(([name, versions]) => ({ name, versions: versions.sort((p, q) => compareVersions(p.version, q.version)) }));
  }

  /** Every whitespace-separated term must appear (case-insensitive) in the name, the version, or (optionally) the schema text. */
  const haystacks = new WeakMap();   // lower-cased searchable text per contract, built once, not on every keystroke
  function matches(contract, query, inSchema) {
    const terms = query.toLowerCase().split(/\s+/).filter(Boolean);
    if (terms.length === 0) return true;
    let entry = haystacks.get(contract);
    if (!entry) haystacks.set(contract, (entry = {}));
    const key = inSchema ? "full" : "short";
    entry[key] ??= (contract.name + " " + contract.version + (inSchema ? " " + JSON.stringify(contract.schema) : "")).toLowerCase();
    return terms.every((t) => entry[key].includes(t));
  }

  /** Groups with only the versions that match; groups with none are dropped. */
  function filterGroups(groups, query, inSchema) {
    return groups
      .map((g) => ({ name: g.name, versions: g.versions.filter((c) => matches(c, query, inSchema)) }))
      .filter((g) => g.versions.length > 0);
  }

  function typeText(schema) {
    if (!schema || typeof schema !== "object") return "";
    if (Array.isArray(schema.type)) return schema.type.join(" | ");
    if (schema.type) return schema.format ? schema.type + " (" + schema.format + ")" : String(schema.type);
    if (schema.enum) return "enum";
    if (schema.const !== undefined) return "const";
    if (schema.oneOf || schema.anyOf) return "oneOf";
    if (schema.$ref) return "$ref";
    return "";
  }

  function resolveRef(root, ref) {
    if (typeof ref !== "string" || !ref.startsWith("#")) return null;   // only same-document references
    let node = root;
    for (const raw of ref.slice(1).split("/").filter(Boolean)) {
      let part;
      try { part = decodeURIComponent(raw); } catch { return null; }   // a malformed escape in a published schema is an unresolvable reference
      part = part.replace(/~1/g, "/").replace(/~0/g, "~");
      if (node === null || typeof node !== "object" || !(part in node)) return null;
      node = node[part];
    }
    return node;
  }

  /** The schema with same-document $ref followed and allOf merged, so its properties and required list are directly visible. */
  function flatten(root, schema, seen) {
    seen = seen || new Set();
    if (!schema || typeof schema !== "object") return {};
    if (schema.$ref) {
      if (seen.has(schema.$ref)) return {};
      const target = resolveRef(root, schema.$ref);
      if (!target) return schema;
      const { $ref, ...rest } = schema;
      const base = flatten(root, target, new Set([...seen, $ref]));
      return { ...base, ...rest, properties: { ...(base.properties || {}), ...(rest.properties || {}) } };
    }
    if (Array.isArray(schema.allOf)) {
      const merged = { ...schema };
      delete merged.allOf;
      const properties = { ...(merged.properties || {}) };
      const required = new Set(merged.required || []);
      for (const part of schema.allOf) {
        const flat = flatten(root, part, seen);
        Object.assign(properties, flat.properties || {});
        for (const r of flat.required || []) required.add(r);
      }
      merged.properties = properties;
      merged.required = [...required];
      return merged;
    }
    return schema;
  }

  /** Flattens an object schema into table rows {path, type, required, note}; nested objects, array items, $defs references and allOf are followed. */
  function fieldRows(schema, prefix, depth, out, root) {
    out = out || [];
    prefix = prefix || "";
    depth = depth || 0;
    root = root || schema;
    if (!schema || typeof schema !== "object" || depth > 6) return out;
    schema = flatten(root, schema);
    const required = new Set(Array.isArray(schema.required) ? schema.required : []);
    for (const [name, raw] of Object.entries(schema.properties || {})) {
      const sub = flatten(root, raw);
      const path = prefix ? prefix + "." + name : name;
      const notes = [];
      if (sub && typeof sub === "object") {
        if (sub.description) notes.push(String(sub.description));
        if (Array.isArray(sub.enum)) notes.push("one of: " + sub.enum.map((v) => JSON.stringify(v)).join(", "));
        for (const k of ["minimum", "maximum", "minLength", "maxLength", "pattern", "minItems", "maxItems"])
          if (sub[k] !== undefined) notes.push(k + " " + sub[k]);
        if (Array.isArray(sub.oneOf) || Array.isArray(sub.anyOf)) notes.push("alternatives: see the Schema tab");
      }
      out.push({ path, type: typeText(sub), required: required.has(name), note: notes.join("; ") });
      if (sub && sub.type === "object") fieldRows(sub, path, depth + 1, out, root);
      const items = sub && sub.type === "array" && sub.items ? flatten(root, sub.items) : null;
      if (items && items.type === "object") fieldRows(items, path + "[]", depth + 1, out, root);
    }
    return out;
  }

  function hashFor(name, version) {
    return "#/" + encodeURIComponent(name) + (version ? "/" + encodeURIComponent(version) : "");
  }

  function routeFromHash(hash) {
    try {
      const parts = String(hash || "").replace(/^#\/?/, "").split("/").filter(Boolean).map(decodeURIComponent);
      return { name: parts[0] || null, version: parts[1] || null };
    } catch {
      return { name: null, version: null };   // a malformed %-escape in a shared link is "no selection", not an error
    }
  }

  /** A short sentence for an API problem response; never includes request headers. */
  function problemText(status, body) {
    if (status === 401) return "The registry needs a bearer token. Use the Token button.";
    if (status === 403) return (body && body.detail) || "The token may not read this.";
    return (body && (body.detail || body.title)) || "The registry answered " + status + ".";
  }

  const core = { flatten, compareVersions, groupContracts, matches, filterGroups, fieldRows, typeText, hashFor, routeFromHash, problemText };
  if (typeof module !== "undefined" && module.exports) module.exports = core;
  root.PolyTransitCatalog = core;
  if (typeof document === "undefined") return;

  // ---- the page ---------------------------------------------------------------------------------------------------------------------

  const $ = (id) => document.getElementById(id);
  const state = { groups: [], token: null, selected: { name: null, version: null }, tab: "fields" };

  function el(tag, props, ...children) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(props || {})) {
      if (k === "class") node.className = v;
      else if (k === "text") node.textContent = v;
      else if (v !== false && v !== null && v !== undefined) node.setAttribute(k, v === true ? "" : v);
    }
    for (const c of children) if (c !== null && c !== undefined) node.append(c);
    return node;
  }

  class ApiError extends Error {
    constructor(status, message) { super(message); this.status = status; }
  }

  async function api(path) {
    const headers = { Accept: "application/json" };
    if (state.token) headers.Authorization = "Bearer " + state.token;
    let response;
    // Relative to the page (/catalog/), so a registry mounted under a path prefix by a reverse proxy keeps working.
    try { response = await fetch(".." + path, { headers, cache: "no-store", credentials: "omit", referrerPolicy: "no-referrer" }); }
    catch { throw new ApiError(0, "The registry could not be reached."); }
    let body = null;
    try { body = await response.json(); } catch { /* not JSON */ }
    if (!response.ok) throw new ApiError(response.status, problemText(response.status, body));
    return body;
  }

  function setAuthState() {
    $("authState").textContent = state.token ? "token in use" : "";
  }

  function showError(target, error) {
    target.replaceChildren(el("p", { class: "error", role: "alert", text: error.message }));
    if (error.status === 401) $("tokenForm").hidden = false;
  }

  function forget() {
    // Nothing fetched with a previous token may stay visible once the token changes or a load fails.
    state.groups = [];
    state.selected = { name: null, version: null };
    $("detail").replaceChildren(el("p", { class: "hint", text: "Choose a contract on the left." }));
  }

  let loads = 0;
  async function load() {
    const mine = ++loads;
    forget();
    $("list").replaceChildren(el("p", { class: "none", text: "Loading…" }));
    try {
      const groups = groupContracts(await api("/contracts"));
      if (mine !== loads) return;   // a newer load (another token) has started: this answer belongs to the old one
      state.groups = groups;
      renderList();
      await showRoute();
    } catch (e) {
      if (mine === loads) showError($("list"), e);
    }
  }

  function renderList() {
    const groups = filterGroups(state.groups, $("q").value, $("inSchema").checked);
    const list = $("list");
    if (groups.length === 0) {
      list.replaceChildren(el("p", { class: "none", text: state.groups.length ? "No contract matches." : "The registry holds no contracts you may read." }));
      return;
    }
    list.replaceChildren(...groups.map((g) =>
      el("div", { class: "group" },
        el("div", { class: "name", text: g.name }),
        el("div", { class: "versions" }, ...g.versions.map((c) => {
          const current = state.selected.name === c.name && state.selected.version === c.version;
          return el("a", { href: hashFor(c.name, c.version), "aria-current": current ? "true" : false, text: c.version });
        })))));
  }

  function copyButton(getText, label) {
    const button = el("button", { type: "button", text: label || "Copy" });
    button.addEventListener("click", async () => {
      try { await navigator.clipboard.writeText(getText()); button.textContent = "Copied"; }
      catch { button.textContent = "Copy failed"; }
      setTimeout(() => { button.textContent = label || "Copy"; }, 1500);
    });
    return button;
  }

  async function showRoute() {
    const { name, version } = routeFromHash(location.hash);
    state.selected = { name, version };
    const detail = $("detail");
    if (!name) { detail.replaceChildren(el("p", { class: "hint", text: "Choose a contract on the left." })); renderList(); return; }
    const group = state.groups.find((g) => g.name === name);
    if (!group) { detail.replaceChildren(el("p", { class: "error", text: "No contract named " + name + " (or you may not read it)." })); renderList(); return; }
    const contract = group.versions.find((c) => c.version === version) || group.versions[group.versions.length - 1];
    state.selected = { name, version: contract.version };
    renderList();
    renderDetail(group, contract);
  }

  function renderDetail(group, contract) {
    const tabs = [["fields", "Fields"], ["schema", "Schema"], ["example", "Example"], ["changes", "Changes"]];
    const body = el("div");
    const detail = $("detail");
    detail.replaceChildren(
      el("div", { class: "title" },
        el("h2", { text: contract.name + ":" + contract.version }),
        copyButton(() => contract.name + ":" + contract.version, "Copy identity")),
      el("div", { class: "meta", text: contract.schemaType + " " + contract.schemaVersion + " · " + contract.hash }),
      el("div", { class: "tabs" }, ...tabs.map(([id, label]) => {
        const b = el("button", { type: "button", "aria-pressed": state.tab === id ? "true" : "false", text: label });
        b.addEventListener("click", () => { state.tab = id; renderDetail(group, contract); });
        return b;
      })),
      body);
    if (state.tab === "fields") renderFields(body, contract);
    else if (state.tab === "schema") renderSchema(body, contract);
    else if (state.tab === "example") renderExample(body, contract);
    else renderChanges(body, group.name, contract);
  }

  function renderFields(body, contract) {
    const rows = fieldRows(contract.schema);
    if (rows.length === 0) { body.append(el("p", { class: "hint", text: "This schema declares no properties; see the Schema tab." })); return; }
    body.append(el("table", {},
      el("thead", {}, el("tr", {}, ...["Field", "Type", "Required", "Notes"].map((h) => el("th", { text: h })))),
      el("tbody", {}, ...rows.map((r) => el("tr", {},
        el("td", { class: "mono", text: r.path }), el("td", { text: r.type }),
        el("td", {}, el("span", { class: "badge " + (r.required ? "ok" : ""), text: r.required ? "required" : "optional" })),
        el("td", { text: r.note }))))));
  }

  function renderSchema(body, contract) {
    const text = JSON.stringify(contract.schema, null, 2);
    body.append(el("div", { class: "bar" }, copyButton(() => text, "Copy schema")), el("pre", { text }));
  }

  async function renderExample(body, contract) {
    body.append(el("p", { class: "hint", text: "Loading…" }));
    try {
      const result = await api("/contracts/" + encodeURIComponent(contract.name) + "/" + encodeURIComponent(contract.version) + "/example");
      const text = JSON.stringify(result.example, null, 2);
      body.replaceChildren(
        el("div", { class: "bar" }, copyButton(() => text, "Copy example"),
          el("span", { class: "badge " + (result.verified ? "ok" : "warn"), text: result.verified ? "validates against the schema" : "could not be verified against the schema" }),
          el("span", { class: "meta", text: result.source === "schema" ? "taken from the schema's own examples/const/default/enum" : "generated from the schema" })),
        el("pre", { text }));
    } catch (e) { showError(body, e); }
  }

  const VERDICT = { compatible: "ok", incompatible: "bad", indeterminate: "warn" };

  async function renderChanges(body, name, contract) {
    body.append(el("p", { class: "hint", text: "Loading…" }));
    try {
      const result = await api("/contracts/" + encodeURIComponent(name) + "/changes");
      const entries = result.versions.slice().reverse();
      body.replaceChildren(...entries.map((v) => {
        const box = el("div", { class: "change" }, el("h3", { text: v.previous ? v.previous + " → " + v.version : v.version + " (first version)" }));
        if (!v.compatibility) { box.append(el("p", { class: "hint", text: "Nothing earlier to compare with." })); return box; }
        const list = [];
        const s = v.summary;
        for (const [label, items] of [["Fields added", s.propertiesAdded], ["Fields removed", s.propertiesRemoved], ["Now required", s.requiredAdded], ["No longer required", s.requiredRemoved]])
          if (items.length) list.push(el("li", { text: label + ": " + items.join(", ") }));
        const directions = ["backward", "forward"].map((d) => {
          const found = v.compatibility.findings.filter((f) => f.direction === d);
          const verdict = found.some((f) => f.verdict === "incompatible") ? "incompatible" : found.length ? "indeterminate" : "compatible";
          return el("li", {}, el("span", { class: "badge " + VERDICT[verdict], text: d + ": " + verdict }), " ",
            d === "backward" ? "(consumers on the new version can read old messages)" : "(consumers on the old version can read new messages)",
            found.length ? el("ul", {}, ...found.map((f) => el("li", { text: f.path + " · " + f.code + " · " + f.message }))) : null);
        });
        box.append(list.length ? el("ul", {}, ...list) : el("p", { class: "hint", text: "No top-level field changes." }), el("ul", {}, ...directions));
        return box;
      }));
      if (entries.length === 0) body.append(el("p", { class: "hint", text: "No versions." }));
    } catch (e) { showError(body, e); }
  }

  function init() {
    $("q").addEventListener("input", renderList);
    $("inSchema").addEventListener("change", renderList);
    window.addEventListener("hashchange", showRoute);
    $("authButton").addEventListener("click", () => { $("tokenForm").hidden = !$("tokenForm").hidden; if (!$("tokenForm").hidden) $("token").focus(); });
    $("tokenForm").addEventListener("submit", (event) => {
      event.preventDefault();
      state.token = $("token").value.trim() || null;
      $("token").value = "";   // the field never keeps the token once it is in use
      $("tokenForm").hidden = true;
      setAuthState();
      load();
    });
    $("tokenClear").addEventListener("click", () => { state.token = null; $("token").value = ""; setAuthState(); load(); });
    setAuthState();
    load();
  }
  init();
})(typeof globalThis !== "undefined" ? globalThis : this);
