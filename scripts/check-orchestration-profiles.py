#!/usr/bin/env python3
"""Check the design-time wire examples with JSON Schema and the selected local profile."""
import argparse
import hashlib
import json
from pathlib import Path

from jsonschema import Draft202012Validator

DIRECTORY = Path(__file__).resolve().parents[1] / "docs/developer/orchestration-readiness"
BINDING = ("operation_id", "effect_id", "source_connection_id", "target_connection_id",
           "source_generation", "target_generation", "nonce")
PUBLICATION = ("operation_id", "effect_id", "publication_id", "notice_id", "target_connection_id",
               "target_generation", "owner_incarnation", "track_set_sha256")
TRACK = ("stream_id", "stream_revision", "stream_generation", "physical_receiver_incarnation",
         "codec_binding_id", "medium")


def track_values(tracks):
    return sorted([tuple(track[field] for field in TRACK) for track in tracks])


def validate_example(payload, context):
    """Compare normalized wire observations to the issuer's reserved original state."""
    kind = payload.get("type", "history")
    if kind == "history":
        refs = payload["attachments"]
        if len({ref["id"] for ref in refs}) != len(refs):
            return "duplicate-reference"
        if any(ref != context["readable_refs"].get(ref["id"]) for ref in refs):
            return "hidden-or-substituted-reference"
        expanded = "attachment_details" in payload
        if expanded != context["expand"]:
            return "history-expansion"
        if expanded and [d["reference"] for d in payload["attachment_details"]] != refs:
            return "expansion-references"
        return "accept"
    if not context["negotiated"] or not context["current_authority"]:
        return "unauthorized"
    if context["expired"]:
        return "expired"
    if payload.get("remaining_ms", 0) > context["effective_local_limit_ms"]:
        return "exceeds-effective-cap"
    if kind in ("handoff.challenge", "handoff.readiness"):
        if any(payload[key] != context["original"][key] for key in BINDING):
            return "wrong-operation-or-generation"
        tracks = payload["tracks"]
        if len({track["stream_id"] for track in tracks}) != len(tracks):
            return "duplicate-track"
        if track_values(tracks) != track_values(context["required_tracks"]):
            return "missing-or-substituted-track"
        if kind == "handoff.readiness":
            for track in tracks:
                if track["medium"] == "video" and track["keyframe_witness_id"] != context["keyframes"].get(track["stream_id"]):
                    return "wrong-keyframe-witness"
        return "accept"
    if any(payload[field] != context["publication"][field] for field in PUBLICATION):
        return "wrong-publication"
    if kind == "handoff.presented":
        if set(payload["presented_track_ids"]) != {track["stream_id"] for track in context["required_tracks"]}:
            return "incomplete-takeover"
    return "accept"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=DIRECTORY)
    directory = parser.parse_args().directory
    load = lambda name: json.loads((directory / name).read_text())
    schema = load("wire-profiles.schema.json")
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    suite = load("profile-vectors.json")
    for example in suite["vectors"]:
        context = {**suite["context"], **example.get("context_overrides", {})}
        result = ("invalid-wire-shape" if not validator.is_valid(example["payload"])
                  else validate_example(example["payload"], context))
        if result != example["expect"]:
            raise SystemExit(f"{example['id']}: expected {example['expect']}, observed {result}")
    expected_tracks = sorted(suite['context']['required_tracks'], key=lambda track: track['stream_id'])
    canonical = json.dumps(expected_tracks, sort_keys=True, separators=(',', ':')).encode('ascii')
    if hashlib.sha256(canonical).hexdigest() != suite['context']['publication']['track_set_sha256']:
        raise SystemExit("Original track set digest mismatch")
    limits = load("profiles.json")["limits"]
    checks = [
        limits["readiness_ms"] <= limits["prepare_ms"],
        0 < limits["drain_ms"] <= limits["notice_ttl_ms"],
        limits["retry_offsets_ms"] == sorted(set(limits["retry_offsets_ms"])),
        limits["retry_offsets_ms"][0] == 0,
        limits["retry_offsets_ms"][-1] < limits["notice_ttl_ms"],
        limits["outbox_per_owner"] <= limits["effects_per_owner"] <= limits["effects_per_tenant"] <= limits["effects_per_process"],
        limits["outbox_per_owner"] <= limits["outbox_per_tenant"] <= limits["outbox_per_process"],
    ]
    if not all(checks):
        raise SystemExit("Inconsistent design profile capacities or deadlines")
    print(f"Validated {len(suite['vectors'])} profile vectors and local capacity/deadline relationships.")


if __name__ == "__main__":
    main()
