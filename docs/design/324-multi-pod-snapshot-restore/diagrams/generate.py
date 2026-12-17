#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Generate the SVG diagrams of SNEP-324.

Run `python3 generate.py` from any directory; it rewrites every *.svg next to
this file. Sequence diagrams are plain data (actors and steps) rendered by
`sequence()`, so a change to a flow is an edit to its step list. Text widths
are measured with Liberation Sans, which is metric-compatible with Arial and
Helvetica, and fall back to an estimate, with a warning, when that font is not
installed.
"""

import os
import warnings
from xml.sax.saxutils import escape

try:
    from PIL import ImageFont
except ImportError:  # pragma: no cover - the estimate below is good enough
    ImageFont = None

HERE = os.path.dirname(os.path.abspath(__file__))
# Every SVG carries this script's own license header. Spelling it out in a
# string would put the identifier mid-line, which hack/verify-spdx-format.sh
# refuses.
with open(os.path.abspath(__file__), encoding="utf-8") as _script:
    LICENSE_HEADER = "<!-- " + "\n     ".join(
        line[2:].rstrip("\n") for line in _script if line.startswith("# SPDX-")
    ) + " -->\n"
FONTS = {
    False: "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    True: "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
}
_font_cache = {}


def tw(text, size, bold=False):
    """Rendered width of text, with a small safety margin."""
    key = (size, bold)
    if key not in _font_cache:
        font = None
        if ImageFont is not None:
            try:
                font = ImageFont.truetype(FONTS[bold], size)
            except OSError:
                font = None
        if font is None:
            missing = "Pillow is not installed" if ImageFont is None else f"{FONTS[bold]} is not available"
            warnings.warn(f"{missing}, so text widths are estimated and the SVGs will change", stacklevel=2)
        _font_cache[key] = font
    font = _font_cache[key]
    if font is None:
        return len(text) * size * (0.6 if bold else 0.55)
    return font.getlength(text) * 1.06


def wrap(text, width, size, bold=False):
    lines, cur = [], ""
    for word in text.split(" "):
        cand = cur + " " + word if cur else word
        if cur and tw(cand, size, bold) > width:
            lines.append(cur)
            cur = word
        else:
            cur = cand
    if cur:
        lines.append(cur)
    return lines


# Colors follow one rule across every figure: purple is the coordination
# session, teal is Snapshot code on the node, amber is a CUDA Checkpoint phase,
# gray is Kubernetes or the workload. A dark palette applies automatically.
CSS = """
text{font-family:Helvetica,Arial,"Liberation Sans",sans-serif}
.bg{fill:#ffffff;stroke:#d0d7de}
.tx{fill:#1f2328}.tm{fill:#59636e}
.life{stroke:#c3c9d0}.arw{stroke:#57606a}.arwp{stroke:#7F77DD}
.ahp{stroke:#57606a;fill:none}.ahpp{stroke:#7F77DD;fill:none}
.frm{stroke:#9aa3ad;fill:none}.tag{fill:#f6f8fa;stroke:#9aa3ad}.tagt{fill:#424a53}
.note{fill:#f6f8fa;stroke:#c3c9d0}.notet{fill:#424a53}
.rnd{fill:#E1F5EE;fill-opacity:.55;stroke:#5DCAA5}.rndtag{fill:#E1F5EE;stroke:#1D9E75}.rndt{fill:#085041}
.cont{fill:none;stroke:#9aa3ad}.neutral{fill:#f6f8fa;stroke:#9aa3ad}
.k-p{fill:#EEEDFE;stroke:#534AB7}.k-p-t{fill:#3C3489}.k-p-s{fill:#534AB7}
.k-t{fill:#E1F5EE;stroke:#0F6E56}.k-t-t{fill:#085041}.k-t-s{fill:#0F6E56}
.k-g{fill:#F1EFE8;stroke:#5F5E5A}.k-g-t{fill:#444441}.k-g-s{fill:#5F5E5A}
.k-a{fill:#FAEEDA;stroke:#854F0B}.k-a-t{fill:#633806}.k-a-s{fill:#854F0B}
.k-r{fill:#FCEBEB;stroke:#A32D2D}.k-r-t{fill:#791F1F}.k-r-s{fill:#A32D2D}
.dot{fill:#1f2328}
@media (prefers-color-scheme: dark){
.bg{fill:#0d1117;stroke:#30363d}
.tx{fill:#e6edf3}.tm{fill:#9198a1}
.life{stroke:#3d444d}.arw{stroke:#9198a1}.ahp{stroke:#9198a1}
.frm{stroke:#57606a}.tag{fill:#151b23;stroke:#57606a}.tagt{fill:#d1d7e0}
.note{fill:#151b23;stroke:#3d444d}.notet{fill:#d1d7e0}
.rnd{fill:#085041;fill-opacity:.35;stroke:#1D9E75}.rndtag{fill:#085041;stroke:#5DCAA5}.rndt{fill:#E1F5EE}
.cont{stroke:#57606a}.neutral{fill:#151b23;stroke:#57606a}
.k-p{fill:#3C3489;stroke:#AFA9EC}.k-p-t{fill:#EEEDFE}.k-p-s{fill:#CECBF6}
.k-t{fill:#085041;stroke:#5DCAA5}.k-t-t{fill:#E1F5EE}.k-t-s{fill:#9FE1CB}
.k-g{fill:#444441;stroke:#B4B2A9}.k-g-t{fill:#F1EFE8}.k-g-s{fill:#D3D1C7}
.k-a{fill:#633806;stroke:#EF9F27}.k-a-t{fill:#FAEEDA}.k-a-s{fill:#FAC775}
.k-r{fill:#791F1F;stroke:#F09595}.k-r-t{fill:#FCEBEB}.k-r-s{fill:#F7C1C1}
.dot{fill:#e6edf3}
}
"""

MARKERS = (
    '<defs>'
    '<marker id="ah" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" '
    'markerHeight="7" orient="auto-start-reverse"><path class="ahp" '
    'd="M1.5 1L8.5 5L1.5 9" stroke-width="1.5" stroke-linecap="round" '
    'stroke-linejoin="round"/></marker>'
    '<marker id="ahP" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" '
    'markerHeight="7" orient="auto-start-reverse"><path class="ahpp" '
    'd="M1.5 1L8.5 5L1.5 9" stroke-width="1.5" stroke-linecap="round" '
    'stroke-linejoin="round"/></marker>'
    '</defs>'
)


def svg(name, width, height, title, desc, body):
    doc = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        + LICENSE_HEADER
        + '<!-- Generated by generate.py: edit the script, not this file. -->\n'
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width:.0f}" height="{height:.0f}" '
        f'viewBox="0 0 {width:.0f} {height:.0f}" role="img" aria-labelledby="title desc">\n'
        f'<title id="title">{escape(title)}</title>\n<desc id="desc">{escape(desc)}</desc>\n'
        f'<style>{CSS}</style>\n{MARKERS}\n'
        f'<rect class="bg" x="0.5" y="0.5" width="{width - 1:.0f}" height="{height - 1:.0f}" rx="10"/>\n'
        + "\n".join(body)
        + "\n</svg>\n"
    )
    with open(os.path.join(HERE, name), "w", encoding="utf-8") as f:
        f.write(doc)


def T(x, y, s, cls, size=13, bold=False, anchor="middle"):
    weight = 700 if bold else 400
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" class="{cls}" font-size="{size}" '
        f'font-weight="{weight}" text-anchor="{anchor}" dominant-baseline="central">'
        f"{escape(s)}</text>"
    )


def box(x, y, w, h, kind, title, sub=None, rx=8):
    out = [f'<rect class="k-{kind}" x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="{rx}" stroke-width="0.8"/>']
    cx = x + w / 2
    if sub:
        out.append(T(cx, y + h / 2 - 9, title, f"k-{kind}-t", 14, True))
        out.append(T(cx, y + h / 2 + 10, sub, f"k-{kind}-s", 12))
    else:
        out.append(T(cx, y + h / 2, title, f"k-{kind}-t", 14, True))
    return out


def line(x1, y1, x2, y2, cls="arw", marker="ah", dash=None, both=False, width=1.2):
    d = f' stroke-dasharray="{dash}"' if dash else ""
    start = f' marker-start="url(#{marker})"' if both else ""
    end = f' marker-end="url(#{marker})"' if marker else ""
    return f'<line class="{cls}" x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" stroke-width="{width}"{d}{start}{end}/>'


def path(d, cls="arw", marker="ah", dash=None, width=1.2):
    da = f' stroke-dasharray="{dash}"' if dash else ""
    return f'<path class="{cls}" d="{d}" fill="none" stroke-width="{width}"{da} marker-end="url(#{marker})"/>'


# ---------------------------------------------------------------------------
# Sequence diagrams
#
# Steps:
#   ("m", from, to, label[, reply])  message; reply=1 draws a dashed arrow
#   ("s", actor, label)              action on one lifeline
#   ("n", a, b, label)               note spanning two lifelines
#   ("g", label) / ("e", label)      frame (alt, par) and its else branch
#   ("r", label)                     round band, the pattern of figure 3
#   ("x",)                           closes the innermost frame or band
# ---------------------------------------------------------------------------


def sequence(name, title, desc, actors, steps, width=900):
    W, M, FS, LH = width, 20, 13, 16
    n = len(actors)
    col = (W - 2 * M) / n
    bw = min(col - 14, 160)
    X = {a[0]: M + col * (i + 0.5) for i, a in enumerate(actors)}
    K = {a[0]: a[3] for a in actors}
    parts, frames, stack = [], [], []
    y = 80

    for st in steps:
        kind = st[0]
        if kind == "m":
            src, dst, label = st[1], st[2], st[3]
            reply = len(st) > 4 and st[4]
            x1, x2 = X[src], X[dst]
            avail = max(abs(x2 - x1) - 24, 290)
            lines = wrap(label, avail, FS)
            lw = max(tw(s, FS) for s in lines)
            cx = min(max((x1 + x2) / 2, M + lw / 2 + 6), W - M - lw / 2 - 6)
            y += 4
            for i, s in enumerate(lines):
                parts.append(T(cx, y + i * LH + LH / 2, s, "tx", FS))
            y += len(lines) * LH + 4
            step = 1 if x2 > x1 else -1
            parts.append(line(x1, y, x2 - step * 2, y, dash="5 4" if reply else None))
            y += 8
        elif kind == "s":
            actor, label = st[1], st[2]
            k = K[actor]
            lines = wrap(label, 230, FS)
            w = max(tw(s, FS) for s in lines) + 26
            h = len(lines) * LH + 12
            bx = min(max(X[actor] - w / 2, M), W - M - w)
            y += 6
            parts.append(f'<rect class="k-{k}" x="{bx:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h}" rx="5" stroke-width="0.8"/>')
            for i, s in enumerate(lines):
                parts.append(T(bx + w / 2, y + 6 + i * LH + LH / 2, s, f"k-{k}-t", FS))
            y += h + 8
        elif kind == "n":
            xa, xb = sorted((X[st[1]], X[st[2]]))
            w = min(max(xb - xa + 140, 320), W - 2 * M)
            x0 = max(M, min((xa + xb) / 2 - w / 2, W - M - w))
            lines = wrap(st[3], w - 28, 12)
            h = len(lines) * 16 + 12
            y += 6
            parts.append(f'<rect class="note" x="{x0:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h}" rx="5" stroke-width="0.8"/>')
            for i, s in enumerate(lines):
                parts.append(T(x0 + w / 2, y + 6 + i * 16 + 8, s, "notet", 12))
            y += h + 8
        elif kind in ("g", "r"):
            y += 8
            stack.append({"kind": kind, "y0": y, "label": st[1], "elses": []})
            y += 32
        elif kind == "e":
            y += 8
            stack[-1]["elses"].append((y, st[1]))
            y += 30
        elif kind == "x":
            frame = stack.pop()
            y += 8
            frame["y1"] = y
            frame["depth"] = len(stack)
            frames.append(frame)
            y += 6
    assert not stack, f"{name}: unclosed frame"

    bottom = y + 14
    H = bottom + 62
    body = []
    # Round bands sit behind everything else.
    for f in frames:
        if f["kind"] != "r":
            continue
        x0, x1 = 10 + f["depth"] * 9, W - 10 - f["depth"] * 9
        body.append(f'<rect class="rnd" x="{x0}" y="{f["y0"]:.1f}" width="{x1 - x0}" height="{f["y1"] - f["y0"]:.1f}" rx="6" stroke-width="0.8"/>')
    for a in actors:
        body.append(line(X[a[0]], 62, X[a[0]], bottom + 2, cls="life", marker=None, dash="4 4", width=1))
    for f in frames:
        x0, x1 = 10 + f["depth"] * 9, W - 10 - f["depth"] * 9
        tag_w = tw(f["label"], 12, True) + 20
        if f["kind"] == "g":
            body.append(f'<rect class="frm" x="{x0}" y="{f["y0"]:.1f}" width="{x1 - x0}" height="{f["y1"] - f["y0"]:.1f}" rx="6" stroke-width="1"/>')
            body.append(f'<rect class="tag" x="{x0}" y="{f["y0"]:.1f}" width="{tag_w:.1f}" height="22" rx="5" stroke-width="0.8"/>')
            body.append(T(x0 + 10, f["y0"] + 11, f["label"], "tagt", 12, True, "start"))
            for ey, label in f["elses"]:
                body.append(line(x0, ey, x1, ey, cls="frm", marker=None, dash="6 4", width=1))
                body.append(T(x0 + 10, ey + 13, label, "tagt", 12, True, "start"))
        else:
            body.append(f'<rect class="rndtag" x="{x0}" y="{f["y0"]:.1f}" width="{tag_w:.1f}" height="22" rx="5" stroke-width="0.8"/>')
            body.append(T(x0 + 10, f["y0"] + 11, f["label"], "rndt", 12, True, "start"))
    body.extend(parts)
    for a in actors:
        key, label, sub, k = a
        for top in (14, bottom + 6):
            body.extend(box(X[key] - bw / 2, top, bw, 48, k, label, sub or None, rx=7))
    svg(name, W, H, title, desc, body)


ROUND = (
    [("L", "Leader", "lowest relay rank", "t"), ("AA", "Agent A", "leader's node", "t"),
     ("C", "Coordinator", "session", "p"), ("AB", "Agent B", "rank 1 node", "t"),
     ("R", "Relay", "rank 1", "t")],
    [
        ("m", "R", "AB", "Get cuinterpose/<mode>.k.cmd, waits until the deadline"),
        ("m", "AB", "C", "Get on rank 1's connection, relay namespace checked"),
        ("m", "L", "AA", "Insert cuinterpose/<mode>.k.cmd: the step and only its arguments, keyed by rank where needed"),
        ("m", "AA", "C", "Insert on the leader's connection, relay namespace checked"),
        ("m", "C", "AB", "command, written by the leader", 1),
        ("m", "AB", "R", "command", 1),
        ("g", "par · every rank runs the phase at the same time"),
        ("s", "L", "run the step's handler on its own Pod's processes"),
        ("e", "and"),
        ("s", "R", "keep its own entries, run the step's handler on every local process at once"),
        ("x",),
        ("m", "R", "AB", "Insert cuinterpose/<mode>.k.reply.1: status and the step's result"),
        ("m", "AB", "C", "Insert on rank 1's connection"),
        ("m", "R", "AB", "Get the round k+1 command, waits"),
        ("m", "L", "AA", "Get every round k reply"),
        ("m", "AA", "C", "one Get per rank"),
        ("n", "C", "C", "the reads complete as replies arrive, with no timeout of their own: at the deadline the session ends with DeadlineExceeded, and the leader exits with that reason"),
        ("m", "C", "AA", "replies of every rank", 1),
        ("m", "AA", "L", "replies", 1),
        ("s", "L", "check the results, fold them into the group state, delete the round's keys, build round k+1"),
    ],
)

CHECKPOINT = (
    [("O", "Operator", "via API", "g"), ("A", "Agents", "every node", "t"),
     ("C", "Coordinator", "session", "p"), ("L", "Leader", "lowest relay rank", "t"),
     ("R", "Relays", "other ranks", "t"), ("W", "Workload", "processes, shims", "g")],
    [
        ("s", "O", "create the PodGroupSnapshotContent, then a PodSnapshot per member"),
        ("m", "O", "A", "member PodSnapshotContent, naming the group content in spec.podGroup"),
        ("s", "A", "check membership against the group content; read rank, size, deadline, and UID from the request"),
        ("s", "W", "quiesce: no new work on shared memory, communicators, or peers; until CUDA Checkpoint drives NCCL, "
                   "the app also calls NCCL Checkpoint's prepare"),
        ("m", "W", "A", "ready-for-snapshot (readiness probe)"),
        ("m", "A", "C", "connect for (session UID, member ID) with a Pod-bound token"),
        ("m", "C", "A", "read meta {members, ranks, deadline, epoch}", 1),
        ("g", "admission · no side effects"),
        ("m", "A", "C", "all-gather snapshot/admit {Pod IP, Pod UID, containers, relay}"),
        ("m", "C", "A", "payloads of every rank", 1),
        ("m", "A", "L", "run the relay in inspect mode, session socket"),
        ("m", "A", "R", "run the relays in inspect mode, session socket"),
        ("r", "round 1 · INSPECT"),
        ("m", "L", "C", "Insert the round 1 command"),
        ("m", "C", "R", "command", 1),
        ("m", "L", "W", "INSPECT (leader's rank)"),
        ("m", "R", "W", "INSPECT (other ranks)"),
        ("m", "R", "C", "Insert replies with records and fabric handles"),
        ("m", "C", "L", "records of every rank", 1),
        ("x",),
        ("s", "L", "resolve importers by handle, validate the global topology"),
        ("x",),
        ("g", "alt · refused"),
        ("m", "L", "C", "Fail(Refused): the leader's member has not called the admitted barrier"),
        ("m", "C", "A", "ended: every wait returns with the reason", 1),
        ("s", "A", "no record written: source as found, member Failed with reason Refused"),
        ("e", "else · accepted"),
        ("m", "L", "C", "Insert inspect.fabric-peers: each rank's FABRIC peers, and those it shares a multicast object with, then Done"),
        ("m", "L", "A", "relay exits: topology accepted (leader's agent only)"),
        ("m", "A", "C", "Get inspect.fabric-peers once its relay exits: its rank's peers, for the manifest"),
        ("m", "A", "C", "barrier snapshot/admitted, once its own checks pass"),
        ("m", "C", "A", "every member admitted: the attempt commits", 1),
        ("m", "A", "O", "Started condition on its PodSnapshotContent, before anything irreversible"),
        ("m", "A", "W", "beta: CUDA prepare on every process at once, libraries tear down"),
        ("m", "A", "L", "run the relay in prepare mode"),
        ("m", "A", "R", "run the relays in prepare mode"),
        ("r", "rounds 2 and 3 · INSPECT, BEGIN_CHECKPOINT"),
        ("m", "L", "C", "Insert INSPECT, then BEGIN_CHECKPOINT with the creator's kind of each import of unknown kind"),
        ("m", "C", "R", "commands", 1),
        ("m", "L", "W", "INSPECT, then BEGIN_CHECKPOINT (leader's rank)"),
        ("m", "R", "W", "INSPECT, then BEGIN_CHECKPOINT (other ranks)"),
        ("m", "R", "C", "Insert replies with records"),
        ("m", "C", "L", "records of every rank", 1),
        ("x",),
        ("s", "L", "revalidate the topology, refuse a rank that gained a FABRIC peer"),
        ("r", "rounds 4 to 6 · PREPARE_MULTICAST, SAVE_ALLOCATIONS, PREPARE_UNICAST"),
        ("m", "L", "C", "Insert the step and its arguments (in SAVE_ALLOCATIONS, which process saves each allocation)"),
        ("m", "C", "R", "command", 1),
        ("m", "L", "W", "execute (leader's rank)"),
        ("m", "R", "W", "execute (other ranks)"),
        ("m", "R", "C", "Insert replies"),
        ("m", "C", "L", "replies of every rank", 1),
        ("x",),
        ("m", "L", "C", "Insert Done"),
        ("s", "R", "every relay writes cuinterpose.state and exits 0"),
        ("m", "A", "W", "CUDA lock and checkpoint on every process at once"),
        ("m", "A", "C", "barrier snapshot/net-freeze"),
        ("m", "A", "W", "hold the source container's traffic, turn keepalive off on its TCP sockets"),
        ("m", "A", "C", "barrier snapshot/net-held"),
        ("m", "A", "W", "CRIU dump with its network lock skipped: member table in the manifest, the source ends"),
        ("s", "A", "turn keepalive back on in the dumped images, lift the hold once the source's cgroup is empty"),
        ("m", "A", "O", "member Captured on its PodSnapshotContent"),
        ("m", "A", "C", "Leave(captured)"),
        ("s", "O", "bind each member's content; every member Captured: group content and PodGroupSnapshot Ready"),
        ("x",),
    ],
)

RESTORE = (
    [("O", "Operator", "and owner", "g"), ("A", "Agents", "every node", "t"),
     ("N", "nsrestore", "in the Pod", "t"), ("C", "Coordinator", "session", "p"),
     ("L", "Leader", "lowest relay rank", "t"), ("R", "Relays", "other ranks", "t"),
     ("W", "Workload", "restored", "g")],
    [
        ("s", "O", "the owner creates restore Pods that name the snapshot; the first Pod creates the group's PodGroupRestore, where the operator records and claims each Pod"),
        ("m", "O", "A", "group formed: the operator writes its members and pins their Pods"),
        ("s", "A", "preflight: artifact, compatibility, GPU map"),
        ("m", "A", "C", "connect for (session UID, member ID) with a Pod-bound token"),
        ("m", "C", "A", "read meta {members, ranks, deadline, epoch}", 1),
        ("g", "admission · no side effects"),
        ("m", "A", "C", "all-gather snapshot/admit {new IP, capture ID, relay, NVLink fabric if it shared FABRIC memory}"),
        ("m", "C", "A", "payloads of every rank: IP map with the artifact table, checks", 1),
        ("s", "A", "members that shared FABRIC memory: every GPU ready, in one NVLink cluster and clique, and a common multicast clique for a shared multicast object"),
        ("x",),
        ("m", "A", "C", "barrier snapshot/admitted, once its own checks pass"),
        ("m", "C", "A", "every member admitted: the attempt commits", 1),
        ("m", "A", "O", "RestoreStarted condition on the restore Pod, before anything irreversible"),
        ("m", "A", "W", "hold only the preserved connections"),
        ("m", "A", "N", "nsrestore with the IP map, relay session socket, peer sync socket"),
        ("s", "N", "CRIU restore, kept peer sockets in repair mode with keepalive off, group IP remap"),
        ("m", "N", "A", "post-restore: sockets restored, tasks not resumed", 1),
        ("m", "A", "C", "barrier snapshot/sockets-restored"),
        ("m", "C", "A", "every rank restored its sockets", 1),
        ("m", "A", "W", "lift the hold, turn keepalive back on"),
        ("m", "A", "N", "continue"),
        ("s", "N", "CRIU resumes the tasks"),
        ("s", "W", "wait for restore-complete: no shared memory, communicator, or peer use"),
        ("s", "N", "CUDA restore, then unlock; until then a CUDA call blocks"),
        ("m", "N", "L", "run the relay in restore mode"),
        ("m", "N", "R", "run the relays in restore mode"),
        ("r", "round 1 · INSPECT"),
        ("m", "L", "C", "Insert the round 1 command"),
        ("m", "C", "R", "command", 1),
        ("m", "L", "W", "INSPECT (leader's rank)"),
        ("m", "R", "W", "INSPECT (other ranks)"),
        ("m", "R", "C", "Insert replies: saved and current records"),
        ("m", "C", "L", "records of every rank", 1),
        ("x",),
        ("s", "L", "match restored processes to the saved records, validate"),
        ("r", "rounds 2 to 7 · LOAD_ALLOCATIONS, RESTORE_UNICAST, four RESTORE_MULTICAST phases"),
        ("m", "L", "C", "Insert the step and its arguments (the handle table in RESTORE_UNICAST and RESTORE_MULTICAST_IMPORTERS)"),
        ("m", "C", "R", "command", 1),
        ("m", "L", "W", "execute (leader's rank)"),
        ("m", "R", "W", "execute with imports (other ranks)"),
        ("m", "R", "C", "Insert replies with new fabric handles"),
        ("m", "C", "L", "replies of every rank", 1),
        ("x",),
        ("s", "L", "final INSPECT round, compare with the saved records under the handle table, Insert Done"),
        ("m", "R", "N", "relays exit 0", 1),
        ("m", "N", "A", "restore succeeded", 1),
        ("m", "A", "W", "write the rendezvous endpoint in coordination/"),
        ("m", "A", "C", "beta: barrier snapshot/resume"),
        ("m", "A", "W", "beta: CUDA resume on every process, libraries rendezvous (figure 7)"),
        ("m", "A", "C", "barrier snapshot/release"),
        ("m", "C", "A", "every rank reconstructed, release allowed", 1),
        ("m", "A", "W", "write restore-complete with the attempt ID"),
        ("s", "W", "resume; until CUDA Checkpoint drives NCCL, the app first calls NCCL Checkpoint's restore"),
        ("m", "A", "C", "Leave(restored): the session closes and drops its keys"),
    ],
)

LIBRARIES = (
    [("N0", "NCCL rank 0", "comm X, Pod A", "g"), ("AA", "Agent A", "library endpoint", "t"),
     ("C", "Coordinator", "session", "p"), ("AB", "Agent B", "library endpoint", "t"),
     ("Nk", "NCCL rank k", "comm X, Pod B", "g")],
    [
        ("n", "N0", "Nk", "after restore-complete with NCCL Checkpoint today, or during CUDA resume once NCCL restores there"),
        ("s", "N0", "read the endpoint file"),
        ("s", "Nk", "read the endpoint file"),
        ("m", "Nk", "AB", "GET X/uid, polls every 10 ms"),
        ("m", "AB", "C", "Get in the library bucket, waits"),
        ("s", "N0", "create a new unique ID for comm X"),
        ("m", "N0", "AA", "SET X/uid, 128 bytes"),
        ("m", "AA", "C", "Insert in the library bucket"),
        ("m", "C", "AB", "value", 1),
        ("m", "AB", "Nk", "value", 1),
        ("m", "N0", "Nk", "NCCL bootstrap and transport setup over the Pod network, no Snapshot hop"),
        ("s", "N0", "restore continues"),
        ("s", "Nk", "restore continues"),
        ("n", "AA", "AB", "the endpoint speaks the small subset of the Redis protocol that NCCL Checkpoint uses (SET, GET, DEL) and confines the library to the session's library bucket"),
    ],
)

FAILURES = (
    [("L", "Leader", "lowest relay rank", "t"), ("AA", "Agent A", "", "t"),
     ("C", "Coordinator", "session", "p"), ("AB", "Agent B", "", "t"),
     ("R", "Relay", "rank 1", "t")],
    [
        ("g", "alt · refusal before the commit (capture admission)"),
        ("m", "L", "AA", "fail"),
        ("m", "AA", "C", "Fail(Refused): member A has not called the admitted barrier"),
        ("m", "C", "AA", "ended, seen by every watch", 1),
        ("m", "C", "AB", "ended, seen by every watch", 1),
        ("m", "AB", "R", "pending Get returns with the reason", 1),
        ("s", "R", "nothing to undo, since INSPECT only reads; exits with status refused"),
        ("s", "L", "nothing to undo; exits with status refused"),
        ("n", "AA", "AB", "no agent wrote a record, so every workload is left as found and every member is Failed with reason Refused"),
        ("e", "else · error after the commit"),
        ("m", "R", "AB", "fail after a RESTORE_UNICAST error"),
        ("m", "AB", "C", "Fail(MemberFailed): member B called the admitted barrier"),
        ("m", "C", "AA", "ended, naming rank 1", 1),
        ("m", "C", "AB", "ended, naming rank 1", 1),
        ("m", "AA", "L", "pending Get returns with the reason", 1),
        ("s", "L", "exit failed"),
        ("n", "AA", "AB", "each agent acts on its own record: with Started or RestoreStarted it terminates its source or fails "
                          "its restore, without one it leaves a source as found and ends an unreleased restore destination, "
                          "and after restore-complete it leaves the workload running"),
        ("e", "else · agent connection lost or deadline passed"),
        ("s", "C", "rank 1's connection not back within the grace period, or ranks missing at the deadline"),
        ("m", "C", "AA", "ended, naming rank 1", 1),
        ("n", "AA", "AB", "handled as above: each agent acts on its own record"),
        ("x",),
    ],
)


# ---------------------------------------------------------------------------
# Hand-placed figures
# ---------------------------------------------------------------------------


def architecture():
    b = []
    b += box(40, 40, 180, 56, "g", "Kubernetes API", "PodGroup kinds and records")
    b += box(245, 40, 180, 56, "g", "Snapshot operator", "group controllers")
    b += box(450, 40, 190, 56, "p", "Snapshot coordinator", "sessions in embedded NATS")
    b.append(line(223, 68, 242, 68, both=True))
    for x, label in ((40, "Node A"), (350, "Node B")):
        b.append(f'<rect class="cont" x="{x}" y="140" width="290" height="340" rx="16" stroke-width="1" stroke-dasharray="5 4"/>')
        b.append(T(x + 16, 160, label, "tm", 12, anchor="start"))
    for x, rank, relay_sub in ((60, 0, "leader of the group"), (370, 1, "follows the leader")):
        b += box(x, 172, 250, 56, "t", "Snapshot agent", "group executor, session proxy")
        b.append(f'<rect class="neutral" x="{x}" y="248" width="250" height="216" rx="12" stroke-width="0.8"/>')
        b.append(T(x + 234, 268, f"Pod, rank {rank}", "tm", 12, anchor="end"))
        b += box(x + 36, 282, 198, 56, "t", "cuInterpose relay", relay_sub)
        b += box(x + 36, 384, 198, 56, "g", "Workload processes", "cuInterpose, NCCL, CUDA")
        cx = x + 135
        b.append(line(cx, 228, cx, 280))
        b.append(line(cx, 338, cx, 382))
        b.append(path(f"M{x + 18} 228 L{x + 18} 398 L{x + 34} 398"))
    b.append(path("M185 172 L185 120 L520 120 L520 99", cls="arwp", marker="ahP", width=1.6))
    b.append(line(580, 172, 580, 99, cls="arwp", marker="ahP", width=1.6))
    b.append(line(297, 426, 403, 426, dash="4 3", both=True, width=1))
    b.append(line(40, 506, 70, 506, cls="arwp", marker=None, width=1.6))
    b.append(T(80, 506, "Session connection from each agent to the coordinator's embedded NATS (TLS)", "tm", 12, anchor="start"))
    b.append(line(40, 530, 70, 530, marker=None, width=1.2))
    b.append(T(80, 530, "Local hop: inherited socket, per-Pod endpoint, per-process sockets", "tm", 12, anchor="start"))
    b.append(line(40, 554, 70, 554, marker=None, dash="4 3", width=1))
    b.append(T(80, 554, "Workload traffic: GPU fabric and preserved TCP, never through Snapshot", "tm", 12, anchor="start"))
    svg("architecture.svg", 680, 580, "Multi-Pod snapshot architecture",
        "Kubernetes API, Snapshot operator and Snapshot coordinator on top; two nodes, each with a Snapshot agent "
        "and a Pod holding a cuInterpose relay and the workload processes. Agents hold a session connection to the "
        "coordinator; Pods reach the coordinator only through their agent.", b)


def lifecycle():
    """The session has two outcomes; what a failure does to a member is
    decided by the member's own durable record."""
    b = []
    # Session lane.
    b.append(T(30, 26, "Session", "tx", 14, True, "start"))
    b.append('<circle class="dot" cx="38" cy="92" r="6"/>')
    b.append(line(45, 92, 68, 92))
    b += box(70, 70, 170, 44, "p", "Open", "connect, admit, work")
    b += box(540, 40, 170, 44, "t", "Closed")
    b += box(540, 112, 330, 44, "r", "Failed", "every pending wait returns with the reason")
    b.append(path("M240 84 L290 84 L290 62 L538 62"))
    b.append(T(302, 50, "every member has left", "tm", 12, anchor="start"))
    b.append(path("M240 100 L290 100 L290 134 L538 134"))
    b.append(T(302, 122, "any failure, deadline,", "tm", 12, anchor="start"))
    b.append(T(302, 150, "lost member, or cancellation", "tm", 12, anchor="start"))
    # Member lane.
    b.append(T(30, 208, "Each member, as recorded durably by its agent", "tx", 14, True, "start"))
    b += box(30, 240, 250, 52, "t", "No record", "before the commit, or not yet written")
    b += box(330, 240, 250, 52, "a", "Record written", "Started, or RestoreStarted at restore")
    b += box(630, 240, 240, 52, "g", "restore-complete", "restore only, after release")
    b.append(line(280, 266, 328, 266))
    b.append(T(304, 232, "commit", "tm", 12))
    b.append(line(580, 266, 628, 266))
    b.append(T(604, 232, "release", "tm", 12))
    for cx, lines in ((155, ("Capture: the source is left as found;", "restore: the destination is ended")),
                      (455, ("A failure fails the member;", "CRIU never runs twice")),
                      (750, ("A failure only ends", "the rendezvous"))):
        for i, s in enumerate(lines):
            b.append(T(cx, 312 + i * 16, s, "tm", 12))
    svg("session-lifecycle.svg", 900, 350, "Coordination session and member records",
        "The session is open until every member has left, when it closes, or until any failure, deadline, lost "
        "member or cancellation, when it fails and every pending wait returns with the reason. Each member moves from "
        "no record, to a durable record written after the commit and before its first irreversible step, to "
        "restore-complete after release; a failure leaves a capture source without a record as found and ends a "
        "restore destination without one, which holds no workload yet, fails a member with a record, and only ends "
        "the rendezvous for a released member.", b)


def phases():
    """Two columns: each step of a group checkpoint and a group restore, with
    the commit line, and the bracket in which a restored workload waits."""
    b = []
    W, w, H40, gap = 790, 330, 40, 16

    def commit(x, y):
        b.append(T(x, y, "commit", "tm", 12, anchor="start"))
        b.append(line(x + 52, y, x + w, y, cls="frm", marker=None, dash="5 4", width=1.2))

    def column(x, title, steps, y=50):
        """Draw steps down one column and return where each box ends."""
        b.append(T(x + w / 2, 30, title, "tx", 15, True))
        prev, bottoms = None, {}
        for st in steps:
            if st[0] == "COMMIT":
                commit(x, y + 6)
                y += 16
                continue
            if prev is not None:
                b.append(line(x + w / 2, prev, x + w / 2, y - 2))
            b.extend(box(x, y, w, H40, st[0], st[1]))
            prev = y + H40
            bottoms[st[1]] = prev
            y += H40 + gap
        return y, bottoms

    # Checkpoint: every step in sequence.
    ck_bottom, _ = column(30, "Checkpoint", [
        ("g", "Workload quiesces: ready-for-snapshot"),
        ("p", "Admission: all-gather"),
        ("t", "Round: inspect, validate"),
        ("p", "Barrier: admitted"),
        ("COMMIT",),
        ("g", "Record: Started condition"),
        ("a", "Beta: CUDA prepare, libraries tear down"),
        ("t", "Rounds: inspect, begin, revalidate"),
        ("t", "Rounds: destructive phases"),
        ("g", "CUDA lock and checkpoint"),
        ("p", "Barrier: net-freeze"),
        ("g", "Hold the source's traffic"),
        ("p", "Barrier: net-held"),
        ("g", "CRIU dump under the hold"),
    ])

    # Restore: every step in sequence. CRIU stops before the restored tasks
    # resume until every member has restored its sockets.
    x = 390
    y3, bottoms = column(x, "Restore", [
        ("p", "Admission: all-gather, IP map"),
        ("p", "Barrier: admitted"),
        ("COMMIT",),
        ("g", "Record: RestoreStarted condition"),
        ("g", "Hold flows, CRIU restore"),
        ("p", "Barrier: sockets-restored"),
        ("g", "Lift the hold, keepalive on, tasks resume"),
        ("g", "CUDA restore and unlock"),
        ("t", "Rounds: inspect, rebuild, verify"),
        ("g", "Write the rendezvous endpoint"),
        ("p", "Beta: barrier resume"),
        ("a", "Beta: CUDA resume, libraries rendezvous"),
        ("p", "Barrier: release, restore-complete"),
        ("g", "Workload resumes"),
    ])
    wait_top = bottoms["Hold flows, CRIU restore"]
    wait_bottom = bottoms["Barrier: release, restore-complete"]

    # The workload waits from CRIU restore until restore-complete.
    bx = x + w + 14
    b.append(f'<path class="frm" d="M{bx - 6} {wait_top + 2} L{bx} {wait_top + 2} L{bx} {wait_bottom - 2} '
             f'L{bx - 6} {wait_bottom - 2}" fill="none" stroke-width="1.2"/>')
    mid = (wait_top + wait_bottom) / 2
    b.append(f'<g transform="rotate(90 {bx + 14:.1f} {mid:.1f})">'
             + T(bx + 14, mid, "workload waits for restore-complete", "tm", 12) + "</g>")

    ly = max(ck_bottom, y3) + 8
    for i, (k, label) in enumerate((("p", "Session step"), ("t", "cuInterpose rounds"),
                                    ("a", "CUDA Checkpoint phase"), ("g", "Agent or workload step"))):
        lx2 = 30 + i * 175
        b.append(f'<rect class="k-{k}" x="{lx2}" y="{ly}" width="12" height="12" rx="2" stroke-width="0.8"/>')
        b.append(T(lx2 + 18, ly + 6, label, "tm", 12, anchor="start"))
    svg("phases.svg", W, ly + 34, "Phases of a group checkpoint and a group restore",
        "Checkpoint: the workload quiesces and reports ready-for-snapshot, admission all-gather, an INSPECT round, "
        "admitted barrier, commit, the Started record, CUDA prepare (beta), an inspection and a revalidation round, destructive cuInterpose "
        "rounds, CUDA lock and checkpoint, net-freeze barrier, the hold on the source's traffic, net-held barrier, CRIU dump "
        "under the hold. Restore: admission, admitted "
        "barrier, commit, the RestoreStarted record, CRIU restore under a narrow "
        "hold, the sockets-restored barrier, after which the hold lifts and the tasks resume, CUDA restore, the "
        "cuInterpose rounds, the rendezvous endpoint, the resume barrier and CUDA resume once CUDA Checkpoint's resume phase is released (beta), "
        "and the release barrier, after which the workload resumes; the "
        "workload waits from CRIU restore until restore-complete.", b)


def main():
    architecture()
    lifecycle()
    phases()
    sequence("round.svg", "One cuInterpose round",
             "The leader inserts one command that every relay reads, every rank executes it at once, and each relay "
             "inserts a reply that the leader collects.", *ROUND, width=860)
    sequence("checkpoint.svg", "Group checkpoint",
             "Admission with an INSPECT round, the admitted barrier and commit, the Started record, CUDA prepare (beta), an "
             "INSPECT and a BEGIN_CHECKPOINT round, three destructive rounds, CUDA lock and checkpoint, net-freeze barrier, "
             "the hold on the source container's traffic, net-held barrier, CRIU dump with its network lock skipped.",
             *CHECKPOINT, width=960)
    sequence("restore.svg", "Group restore up to release",
             "Admission, commit, CRIU restore under a narrow hold, the sockets-restored barrier before the restored "
             "tasks resume, CUDA restore and the cuInterpose rounds, resume barrier and CUDA resume (beta), release "
             "barrier, and the workload waits from CRIU restore until restore-complete.", *RESTORE, width=1000)
    sequence("library-rendezvous.svg", "Library rendezvous through the session",
             "Rank 0 of a communicator sets a new unique ID through its agent's library endpoint, and the other "
             "ranks read it through theirs.", *LIBRARIES, width=860)
    sequence("failure-paths.svg", "Failure paths",
             "Every failure fails the session; each agent then acts on its own record: no record leaves a capture "
             "source as found and ends an unreleased restore destination, a record fails the member, and "
             "restore-complete leaves it running.", *FAILURES, width=860)


if __name__ == "__main__":
    main()
