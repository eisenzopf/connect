#!/usr/bin/env python3
"""Compare product registrations with reviewed orchestration rule and boundary assignments.

Discovers static registrations, serializers and HTTP mounts. Runtime dispatch,
authenticated adapter normalization, SDK calls and dynamic writers need their
own public-entry/integration proofs.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import runpy


ROOT = Path(__file__).resolve().parents[1]


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def same(actual, expected, label):
    actual, expected = set(actual), set(expected)
    require(actual == expected,
            f"{label}: unreviewed {sorted(actual - expected)!r}, missing {sorted(expected - actual)!r}")


def unique(values, label):
    values = list(values)
    require(len(values) == len(set(values)), f"duplicate {label}")
    return set(values)


def load(path):
    return json.loads(path.read_text())


def discover_envelopes(source):
    body = re.search(r"pub enum Payload\s*\{([^}]+)\}", source).group(1)
    variant = r'\s*#\[serde\(rename = "([\w.-]+)"\)\]\s*(\w+)\(\w+\),'
    require(not re.sub(variant, "", body).strip(), "unclassified UCTP Payload declaration")
    variants = re.findall(variant, body)
    unique((name for name, _ in variants), "wire name")
    unique((tag for _, tag in variants), "wire variant")
    dispatch = re.search(r"pub fn kind\(&self\).*?match self\s*\{([^}]+)\}", source, re.S).group(1)
    arm = r'\s*Self::(\w+)\(_\)\s*=>\s*"([\w.-]+)",'
    require(not re.sub(arm, "", dispatch).strip(), "unclassified UCTP kind arm")
    same(unique(re.findall(arm, dispatch), "wire kind arm"),
         {(tag, name) for name, tag in variants}, "serializer/kind dispatch")
    registry = re.search(r"pub const REGISTRY:.*?= &\[(.*?)\];", source, re.S).group(1)
    row = r'\s*\("([\w.-]+)", (?:true|false), (?:true|false)\),'
    require(not re.sub(row, "", registry).strip(), "unclassified UCTP registry row")
    names = unique(re.findall(row, registry), "wire registry entry")
    same(names, {name for name, _ in variants}, "serializer/registry")
    return names


def discover_methods(root, inventory, route_calls):
    route_methods = {}
    referenced = {}
    sources = {}
    for route in inventory["routes"]:
        path, url = route["source"], route["path"]
        if path not in sources:
            sources[path] = {line: body for _, body, line in route_calls((root / path).read_text())}
        _, handler = sources[path][route["line"]].split(",", 1)
        methods = dict(re.findall(r'\b(get|post|patch|delete|put|head|trace|options)'
                                  r'\(\s*([\w:]+)\s*\)', handler))
        same(methods, {op["method"] for op in route.get("operations", [])}, f"{url} handlers")
        require((path, url) not in route_methods, f"duplicate mount {path} {url}")
        route_methods[path, url] = methods
        for operation in route.get("operations", []):
            method = operation["method"]
            for ref in operation["references"]:
                doc = load(root / ref["document"])
                op_id = doc["paths"][ref["path"]][method]["operationId"]
                key = (ref["document"], ref["pointer"], op_id)
                referenced.setdefault(key, set()).add((path, url, methods[method]))
    return route_methods, referenced


def discover_operations(path, enum):
    source = path.read_text()
    body = re.search(r'#\[serde\(tag = "\w+", rename_all = "snake_case", deny_unknown_fields\)\]'
                     rf'\s*pub enum {enum}\s*\{{(.*?)^\}}', source, re.M | re.S).group(1)
    # Match only the enum's outer level. Reject new unclassified variant forms
    # and per-variant serde overrides rather than silently skipping an entry.
    variants = []
    for line in body.splitlines():
        if not re.match(r"^    \S", line) or line.strip().startswith(("///", "},")):
            continue
        match = re.fullmatch(r"    ([A-Z]\w*)\s*\{(?:\s*\},)?", line)
        require(match is not None, f"unclassified {enum} declaration {line!r}")
        variants.append(re.sub(r"(?<!^)(?=[A-Z])", "_", match[1]).lower())
    return unique(variants, f"{enum} variant")


def check(root):
    docs = root / "docs/developer"
    bindings = load(docs / "orchestration-readiness/contract-bindings.json")
    audit = load(docs / "connect-orchestration-contract-audit.json")
    model = load(root / "orchestration/connect.yaml")
    upstream = root / ".deps/rvoip/crates/uctp/rvoip-uctp/src/v2/payloads.rs"
    require(upstream.is_file(), "prepare the pinned rvoip dependency before checking the UCTP registry")
    names = discover_envelopes(upstream.read_text())
    installed = check_installed_profiles(
        upstream.parent, load(docs / "orchestration-readiness/installed-negotiated-envelopes.json"),
        bindings, model)
    check_envelopes(names, bindings, audit, model, installed)
    helper = runpy.run_path(str(root / "scripts/check-gate6-http-inventory.py"))
    inventory = helper["render"]()
    mounts, operations = discover_methods(root, inventory, helper["route_calls"])
    declarations = unique((
        (str(path.relative_to(root)), "/paths/" + helper["pointer"](url) + "/" + method,
         definition[method]["operationId"])
        for path in (root / "contracts").glob("openapi-*.json")
        for url, definition in load(path)["paths"].items()
        for method in set(definition) & helper["METHODS"]
    ), "OpenAPI declaration")
    same(operations, declarations, "installed vs declared OpenAPI operations")
    expected = {(r["path"], r["route_path"]): r["methods"] for r in bindings["installed_router_registrations"]}
    require(len(expected) == len(bindings["installed_router_registrations"]), "duplicate reviewed mount")
    same(mounts, expected, "HTTP/MCP mounts")
    for key, methods in mounts.items():
        require(methods == expected[key], f"HTTP method/handler changed for {key}")
    reviewed = {(r["source"], r["pointer"], r["operation_id"]): {
        (site["path"], site["route_path"], site["handler"]) for site in r["installed_registrations"]
    } for r in bindings["openapi"]}
    require(len(reviewed) == len(bindings["openapi"]), "duplicate reviewed OpenAPI operation")
    same(operations, reviewed, "OpenAPI operations")
    for key, sites in operations.items():
        same(sites, reviewed[key], f"{key} installed handler")
    for row in bindings["openapi"] + bindings["application"]:
        validate_rules(row["rules"], set(bindings["rule_bindings"]))
    operation_names = discover_operations(root / "crates/connect-protocol/src/lib.rs", "Operation")
    task_names = discover_operations(root / "crates/connect-protocol/src/tasks/request.rs", "TaskCommand")
    same(operation_names, (r["operation"] for r in bindings["application"]), "named operation")
    same(task_names, (r["variant"] for r in bindings["application"] if r["operation"] == "task"), "task action")
    catalog = load(root / "contracts/application-http-dispatch.json")
    samples = catalog["cases"] + catalog["task_cases"]
    require(len(samples) == len(bindings["application"]), "application sample inventory drift")
    for i, (sample, row) in enumerate(zip(samples, bindings["application"])):
        shape = sample["sample"]
        digest = hashlib.sha256(json.dumps(shape, sort_keys=True).encode()).hexdigest()
        require(i == row["case_index"] and digest == row["sample_sha256"]
                and shape["op"] == row["operation"], f"application sample drift for {i}")
        expected = "refused-canonical-fallback" if sample["response_kind"] is None else "allowed-named-extension"
        require(expected == row["expected_dispatch"], f"misclassified named operation sample {i}")
    classifier = root / "crates/connect-protocol/src/application_api.rs"
    digest = hashlib.sha256(classifier.read_bytes()).hexdigest()
    require(all(r["production_classifier"]["file_sha256"] == digest for r in bindings["application"]),
            "application classifier changed; recheck the native codec before relying on the reviewed assignments")
    return dict(uctp_envelopes=len(names), mounts=len(mounts), openapi_declarations=len(operations),
                named_operations=len(operation_names), task_actions=len(task_names),
                classified_samples=len(samples), installed_negotiated=len(installed),
                negotiated_successors_pending_installation=len(set(bindings["negotiated_successor_envelopes"]) - installed))


def validate_rules(rules, catalog):
    require(bool(rules) and len(set(rules)) == len(rules) and set(rules) <= catalog,
            f"missing, unknown or repeated rule classification: {rules}")


def check_installed_profiles(source, review, bindings, model):
    """Keep the audited baseline frozen and review each later registration in both directions."""
    exchange = "auth_peer/exchange.rs"
    receipt = "auth_dispatch/receiver_video_release/publication_receipt.rs"
    same(review["sources"], [exchange, receipt], "negotiated adapter files")
    for filename, digest in review["sources"].items():
        require(hashlib.sha256((source / filename).read_bytes()).hexdigest() == digest,
                f"negotiated adapter changed, recheck {filename}")
    dispatch = (source / exchange).read_text()
    adapter = (source / receipt).read_text()
    rows = {row["id"]: row for row in model["transitions"]}
    for name, binding in review["installed"].items():
        planned = bindings["negotiated_successor_envelopes"].get(name)
        require(planned and all(planned[k] == binding[k] for k in ("direction", "rule")),
                f"wrong negotiated direction or owner for {name}")
        method = binding["adapter"]
        body = re.search(rf"\bfn {re.escape(method)}\(.*?\n    \}}", adapter, re.S)
        require(body and f'"{name}"' in body.group() and f".{method}(" in dispatch,
                f"missing negotiated adapter for {name}")
        require(binding["rows"], f"missing typed rows for {name}")
        for row_id in unique(binding["rows"], f"{name} transition"):
            row = rows.get(row_id)
            require(row and row["family"] == binding["rule"], f"wrong row owner for {name}")
            if binding["direction"] == "server to original target":
                require(binding.get("effect") in row["emit"] and "event" not in binding,
                        f"missing output effect for {name}")
            else:
                require(binding.get("event") == row["on"] and "effect" not in binding,
                        f"wrong normalized event for {name}")
        matching = {row_id for row_id, row in rows.items()
                    if row["family"] == binding["rule"] and
                    (binding.get("effect") in row["emit"] or binding.get("event") == row["on"])}
        same(matching, binding["rows"], f"negotiated transitions for {name}")
    return set(review["installed"])


def check_envelopes(names, bindings, audit, model, installed=frozenset()):
    chart_rules = {row["family"] for row in model["transitions"]}
    boundaries = {row["id"] for row in audit["boundary_rules"]}
    rules = set(bindings["rule_bindings"])
    same(chart_rules | boundaries, rules, "semantic and boundary catalogs")
    reviewed = bindings["envelopes"]
    successors = bindings["negotiated_successor_envelopes"]
    require(installed <= set(successors) and installed.isdisjoint(reviewed),
            "negotiated profile must be new and explicitly reviewed")
    same(names, set(reviewed) | installed, "UCTP registrations")
    audit_roles = {r["type"]: r["entry_role"] for r in audit["envelopes"]}
    same(names - installed, audit_roles, "audited wire roles")
    routed = {}
    for row in model["transitions"]:
        wire = model["events"][row["on"]]["source"].split(":")[0]
        routed.setdefault(wire, set()).add(row["family"])
    for name, entry in reviewed.items():
        validate_rules(entry["rules"], rules)
        role = entry["entry_role"]
        require(role == audit_roles[name], f"misclassified wire role for {name}: {role}")
        semantic = set(entry["rules"]) & chart_rules
        if role == "typed-command-or-native-readiness":
            owners = routed.get(name, set())
            if name == "connection.ready":
                # Baseline readiness normalizes at the adapter. The five
                # separately negotiated successor kinds carry takeover proofs.
                owners = routed.get("prepared-resources", set())
            require(owners and semantic == owners, f"wrong semantic owner for {name}: {sorted(semantic)} vs {sorted(owners)}")
        else:
            require(set(entry["rules"]) & boundaries and name not in routed,
                    f"query, projection or auth envelope routed as a command: {name}")
    same(set(successors) & names, installed, "negotiated UCTP registrations")
    for entry in successors.values():
        require(entry["rule"] in chart_rules, f"unmapped negotiated successor {entry['rule']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    result = check(parser.parse_args().root.resolve())
    print(json.dumps(result, sort_keys=True))
