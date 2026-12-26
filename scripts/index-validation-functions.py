#!/usr/bin/env python3
"""Index enclosing functions and exact invocation sites for the reviewed source references."""
import argparse
import ast
import csv
import hashlib
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import tree_sitter
import tree_sitter_rust
import tree_sitter_typescript

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
OUT = DOC / 'validation/functions.json'
PARSERS = {
    '.ts': tree_sitter.Parser(tree_sitter.Language(tree_sitter_typescript.language_typescript())),
    '.rs': tree_sitter.Parser(tree_sitter.Language(tree_sitter_rust.language())),
}


def python_items(source):
    def walk(node, stack):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            stack = [*stack, node.name]
            if not isinstance(node, ast.ClassDef):
                yield 'definition', node.lineno, node.end_lineno, '.'.join(stack)
        if isinstance(node, ast.Call):
            name = ast.unparse(node.func)
            if re.fullmatch(r'[\w.]+', name):
                yield 'invocation', node.lineno, node.func.end_lineno, name
        for child in ast.iter_child_nodes(node):
            yield from walk(child, stack)
    yield from walk(ast.parse(source), [])


def syntax_items(source, ext):
    root = PARSERS[ext].parse(source).root_node
    if root.has_error:
        raise ValueError('Parse error. Check grammar version before changing reviewed source anchors.')

    def walk(node, scope):
        kind = node.type
        if kind in ('impl_item', 'class_declaration', 'abstract_class_declaration', 'trait_item'):
            name = node.child_by_field_name('type' if kind == 'impl_item' else 'name')
            if name:
                scope = [*scope, name.text.decode()]
        elif kind in ('function_item', 'method_definition', 'function_declaration', 'arrow_function'):
            name = node.child_by_field_name('name')
            if kind == 'arrow_function' and node.parent.type in (
                'pair', 'variable_declarator', 'public_field_definition'
            ):
                name = node.parent.child_by_field_name('key') or node.parent.child_by_field_name('name')
            if name:
                scope = [*scope, name.text.decode()]
                yield 'definition', min(name.start_point.row, node.start_point.row)+1, node.end_point.row+1, (
                    '::' if ext == '.rs' else '.').join(scope)
        elif kind == 'call_expression':
            call = node.child_by_field_name('function')
            if call:
                # Only a lexical call. Macro expansion and dynamic dispatch require trace evidence.
                label = call.text.decode().splitlines()[-1]
                match = re.search(r'[\w]+(?:(?:::|\.)\w+)*$', label)
                if match:
                    yield 'invocation', call.start_point.row+1, call.end_point.row+1, match[0]
        for child in node.named_children:
            yield from walk(child, scope)

    yield from walk(root, [])


def build():
    sites = defaultdict(set)
    with (DOC/'connect-contract-master.csv').open(newline='') as source:
        for row in csv.DictReader(source):
            for ref in [row['source'], *row['refs'].split(' | ')]:
                if match := re.fullmatch(r'((?:crates|sdk)/.+\.(?:rs|py|ts)):(\d+)', ref):
                    sites[match[1]].add(int(match[2]))
    data = {}
    for file, numbers in sorted(sites.items()):
        path = ROOT/file
        raw = path.read_bytes()
        # canonical_calls! contains a literal impl for both signed and HTTP
        # clients. Parse its method bodies without changing line numbers.
        source = raw
        # The pinned TypeScript grammar predates TypeScript 5 type-only
        # star re-exports. They contain no function definitions or calls.
        # Mask only the type modifier and preserve every byte offset.
        if path.suffix == '.ts':
            source = re.sub(rb'(?m)^(export )type(?= \* from ["\'])', rb'\1    ', source)
        # Same grammar gap as the writer inventory: a cfg attribute on a
        # destructured field. Erase only that probe and keep line numbers.
        if path.suffix == '.rs':
            source = re.sub(rb'#\[cfg\(feature = "fault-injection"\)\]\n +fault_hit,', b'\n', source)
        if file == 'crates/connect-client/src/canonical/calls.rs':
            source = raw.replace(b'macro_rules! canonical_calls { ($client:ty) => { impl $client {',
                                 b'impl CanonicalCalls {').replace(b'}; }\ncanonical_calls!', b'\ncanonical_calls!')
        definitions, calls = [], defaultdict(list)
        try:
            for kind, start, end, name in (python_items(raw) if path.suffix == '.py'
                                          else syntax_items(source, path.suffix)):
                if kind == 'definition':
                    definitions.append((start, end, name))
                else:
                    for n in range(start, end+1):
                        if n in numbers and name not in calls[n]:
                            calls[n].append(name)
        except (SyntaxError, ValueError) as exc:
            raise ValueError(file) from exc
        rows = {}
        for number in sorted(numbers):
            inner = min((d for d in definitions if d[0] <= number <= d[1]),
                        key=lambda d: d[1]-d[0], default=None)
            rows[number] = [inner, calls[number]]
        data[file] = dict(sha256=hashlib.sha256(raw).hexdigest(), sites=rows)
    return data


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true')
    args = parser.parse_args()
    # The writer map and the call graph must agree on the same checkout.
    # A changed owner requires separate review before regenerating either.
    subprocess.run([sys.executable, '-B', str(ROOT/'scripts/check-runtime-writer-inventory.py')], check=True)
    data = build()
    text = json.dumps(data, ensure_ascii=False, indent=1)+'\n'
    if args.write:
        OUT.write_text(text)
    if OUT.read_text() != text:
        raise SystemExit('Stale source index. Review functions and regenerate with --write.')
    print(f'{len(data)} files, {sum(len(v["sites"]) for v in data.values())} reviewed source positions.')
