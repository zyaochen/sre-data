#!/usr/bin/env python3
"""Check the articles in book/ against the series rules.

  python3 tools/check_book.py --all                        # every article and the overview
  python3 tools/check_book.py book/01-btree-lsm-wal.md     # one article

ERROR lines fail the run (exit 1); WARN lines are printed for review. The rules:
heading "# DATA-NN｜stage｜title", the opening callout, a 导读 section, numbered citations
that match the reference list one to one, figures that exist and are all used (with captions
matching their figure spec title), a Runbook checklist, prev/next links that resolve, size
thresholds, and word lists (no internal/employer terms, no ledger metaphors, no AI stock phrases).
"""

import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BOOK = ROOT / "book"
FIGURES = ROOT / "figures"
STAGES = {
    "存储引擎",
    "共识与协调",
    "数据库与多活",
    "缓存与流存储",
    "AI 数据底座",
    "索引",
}
MIN_CHARS, MAX_CHARS = 20000, 48000
MIN_FIGS, MIN_REFS, MIN_RUNBOOK_ITEMS = 8, 15, 8

HEADING = re.compile(r"^# DATA-(\d{2})｜([^｜]+)｜(.+)$")
CITE = re.compile(r"\[\[(\d+)\]\]\((\S+?)\)")
REF_LINE = re.compile(r"^\[(\d+)\]\s+.*\((https?://[^)\s]+)\)\s*$")
FIG = re.compile(r"!\[([^\]]*)\]\((assets/[^)\s]+)\)")
LINK = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s#]+\.md)(?:#[^)]*)?\)")
FENCE = re.compile(r"^\s*(`{3,}|~{3,})")

BANNED = [r"公司内部", r"我们公司", r"我司", r"内网"]
BANNED_FILE = Path(
    os.environ.get(
        "CHECK_BOOK_BANNED", Path.home() / ".config" / "check-book" / "banned.txt"
    )
)

TONE_ERRORS = [
    r"回到主线",
    r"第[一二三四五六七八九十\d]+幕",
    r"小结[：:]",
    r"本章将",
    r"下面我们来看",
    r"业界领先",
    r"遥遥领先",
    r"十有八九",
    r"死活",
    r"抽丝剥茧",
]
TONE_WARNS = [r"赋能", r"抓手", r"闭环打通", r"降本增效", r"颠覆"]
# Inline bold is kept for list-item leads, whole-line labels and the opening callouts; elsewhere
# the prose stays plain. Exclamation marks and absolute home paths never belong in the book.
MAX_INLINE_BOLD = 3
BOLD = re.compile(r"\*\*[^*\n]+?\*\*")
BOLD_LEAD = re.compile(
    r"^\s*(?:[-*+]\s+(?:\[[ x]\]\s+)?|\d+\.\s+|>\s*(?:🎯\s*)?(?:[-*]\s+)?)\*\*[^*\n]+?\*\*"
)
HOME_PATH = re.compile(r"/Users/[^/\s]+/|/home/[a-z][^/\s]*/")
LEDGER = re.compile(r"账(?!单|户|号)")
LEDGER_OK = re.compile(r"对账|转账|账务")


def banned_terms():
    extra = []
    if BANNED_FILE.is_file():
        lines = BANNED_FILE.read_text(encoding="utf-8").splitlines()
        extra = [
            ln.strip() for ln in lines if ln.strip() and not ln.lstrip().startswith("#")
        ]
    return BANNED + extra


def strip_code(text):
    """Text with fenced code blocks blanked out (line count kept)."""
    out, fenced = [], None
    for line in text.splitlines():
        m = FENCE.match(line)
        if fenced:
            if m and m.group(1)[0] == fenced[0] and len(m.group(1)) >= len(fenced):
                fenced = None
            out.append("")
            continue
        if m:
            fenced = m.group(1)
            out.append("")
            continue
        out.append(line)
    return "\n".join(out)


def check_article(path):
    errors, warns = [], []
    text = path.read_text(encoding="utf-8")
    prose = strip_code(text)
    lines = text.splitlines()

    m = HEADING.match(lines[0]) if lines else None
    if not m:
        errors.append('first line must be "# DATA-NN｜stage｜title"')
    else:
        if m.group(1) != path.name[:2]:
            errors.append(f"heading number DATA-{m.group(1)} does not match file name")
        if m.group(2) not in STAGES:
            errors.append(f"unknown stage {m.group(2)!r}; one of {sorted(STAGES)}")
    if "> 🎯 **这篇文档解决什么问题**：" not in text:
        errors.append("missing opening callout > 🎯 **这篇文档解决什么问题**：")
    if "使用方式：" not in text:
        errors.append("missing 使用方式： in the opening callout")
    if not re.search(r"^## 导读", text, re.MULTILINE):
        errors.append("missing ## 导读 section")

    # citations: inline [[n]](url) against the reference list under "## 参考文献"
    parts = re.split(r"^## 参考文献\s*$", text, maxsplit=1, flags=re.MULTILINE)
    body, refs_text = parts[0], parts[1] if len(parts) > 1 else ""
    if not refs_text:
        errors.append("missing ## 参考文献 section")
    refs = {}
    for line in refs_text.splitlines():
        r = REF_LINE.match(line.strip())
        if r:
            n = int(r.group(1))
            if n in refs:
                errors.append(f"reference [{n}] listed twice")
            refs[n] = r.group(2)
    cited = {}
    for c in CITE.finditer(strip_code(body)):
        n, url = int(c.group(1)), c.group(2)
        cited.setdefault(n, set()).add(url)
    if refs and sorted(refs) != list(range(1, len(refs) + 1)):
        errors.append(f"reference numbers are not 1..{len(refs)}")
    for n, urls in sorted(cited.items()):
        if n not in refs:
            errors.append(f"[[{n}]] cited but not in the reference list")
        elif urls != {refs[n]}:
            errors.append(
                f"[[{n}]] links to {sorted(urls)} but the list says {refs[n]}"
            )
    for n in sorted(set(refs) - set(cited)):
        errors.append(f"reference [{n}] is never cited")
    if len(refs) < MIN_REFS:
        errors.append(f"{len(refs)} references, need at least {MIN_REFS}")

    # figures
    figs = FIG.findall(prose)
    used = set()
    for alt, src in figs:
        used.add(src)
        if not (BOOK / src).is_file():
            errors.append(f"figure {src} does not exist")
        if not alt.strip():
            errors.append(f"figure {src} has no alt text")
        fm = re.match(r"^assets/([^/]+)/fig-(\d+)\.svg$", src)
        if fm and FIGURES.is_dir():
            spec = FIGURES / fm.group(1) / f"{fm.group(2)}.json"
            if spec.is_file():
                data = json.loads(spec.read_text(encoding="utf-8"))
                if data.get("title") and data["title"] != alt:
                    errors.append(
                        f"figure {src} alt {alt!r} != spec title {data['title']!r}"
                    )
    folder = BOOK / "assets" / path.stem
    for f in sorted(folder.glob("*")) if folder.is_dir() else []:
        if f"assets/{path.stem}/{f.name}" not in used:
            errors.append(f"assets/{path.stem}/{f.name} is not used")
    if len(figs) < MIN_FIGS:
        errors.append(f"{len(figs)} figures, need at least {MIN_FIGS}")

    # runbook checklist: the last ## heading naming Runbook
    heads = list(re.finditer(r"^## [^\n]*Runbook[^\n]*$", body, flags=re.MULTILINE))
    if not heads:
        errors.append("missing a ## …Runbook… section")
    else:
        section = re.split(
            r"^## ", body[heads[-1].end() :], maxsplit=1, flags=re.MULTILINE
        )[0]
        items = len(re.findall(r"^\s*- \[ \] ", section, re.MULTILINE))
        if items < MIN_RUNBOOK_ITEMS:
            errors.append(
                f"Runbook has {items} checklist items, need at least {MIN_RUNBOOK_ITEMS}"
            )

    # links to other articles must resolve; the footer links the index
    for target in LINK.findall(prose):
        if not target.startswith(("http", "../")) and not (BOOK / target).is_file():
            errors.append(f"link to {target} does not resolve")
    if not re.search(r"\[目录\]\((\./)?README\.md\)", "\n".join(lines[-5:])):
        errors.append("footer must link [目录](./README.md)")

    n_chars = len(text)
    if n_chars < MIN_CHARS:
        errors.append(f"{n_chars} characters, need at least {MIN_CHARS}")
    elif n_chars > MAX_CHARS:
        warns.append(f"{n_chars} characters, above {MAX_CHARS}")

    body_prose = strip_code(body)
    errors += word_checks(body_prose, warns)
    errors += [f"absolute home path {m.group(0)!r}" for m in HOME_PATH.finditer(text)]
    errors += math_checks(prose)
    return errors, warns


def math_checks(prose):
    """The site renders inline math only as $`...`$ (hooks.py) and display math as $$...$$ blocks."""
    errors = []
    for n, line in enumerate(prose.splitlines(), 1):
        if line.lstrip().startswith("$$"):
            if "$$`" in line:
                errors.append(
                    f"line {n}: display math must be $$...$$ without backticks"
                )
            continue
        rest = re.sub(r"\$`[^`]*`\$", "", line)
        rest = re.sub(r"`[^`]*`", "", rest)
        if re.search(r"\$[^$\s][^$]*\$", rest):
            errors.append(f"line {n}: inline math must be written $`...`$")
    return errors


def word_checks(prose, warns):
    errors = []
    low = prose.lower()
    for pat in banned_terms():
        for hit in re.finditer(pat, low):
            ctx = prose[max(0, hit.start() - 15) : hit.end() + 15]
            errors.append(f"banned term {hit.group(0)!r} near: {ctx!r}")
    for pat in TONE_ERRORS:
        for hit in re.finditer(pat, prose):
            errors.append(f"stock phrase {hit.group(0)!r}")
    for pat in TONE_WARNS:
        for hit in re.finditer(pat, prose):
            warns.append(f"stock phrase {hit.group(0)!r}")
    for line in prose.splitlines():
        if line.startswith(("- 📎", "📎")):
            continue
        clean = LEDGER_OK.sub("", line)
        for hit in LEDGER.finditer(clean):
            ctx = clean[max(0, hit.start() - 15) : hit.end() + 15]
            errors.append(f"ledger metaphor {hit.group(0)!r} near: {ctx!r}")
    for hit in re.finditer("！", prose):
        ctx = prose[max(0, hit.start() - 15) : hit.end()]
        errors.append(f"exclamation mark near: {ctx!r}")
    inline = 0
    for line in prose.splitlines():
        if re.fullmatch(r"\s*\*\*[^*]+\*\*\s*", line):
            continue
        lead = BOLD_LEAD.match(line)
        inline += len(BOLD.findall(line[lead.end() if lead else 0 :]))
    if inline > MAX_INLINE_BOLD:
        errors.append(
            f"{inline} inline bold spans in prose, keep at most {MAX_INLINE_BOLD}"
        )
    contrast = len(re.findall(r"不是[^。！？\n]{0,40}而是", prose))
    if contrast > 2:
        errors.append(f"{contrast} 不是…而是 sentences, keep at most 2")
    return errors


def check_index(path):
    """The overview: heading, every listed article exists, figure captions match specs, word lists."""
    errors, warns = [], []
    text = path.read_text(encoding="utf-8")
    prose = strip_code(text)
    if not HEADING.match(text.splitlines()[0]):
        errors.append('first line must be "# DATA-00｜索引｜title"')
    for alt, src in FIG.findall(prose):
        if not (BOOK / src).is_file():
            errors.append(f"figure {src} does not exist")
        fm = re.match(r"^assets/([^/]+)/fig-(\d+)\.svg$", src)
        if fm and FIGURES.is_dir():
            spec = FIGURES / fm.group(1) / f"{fm.group(2)}.json"
            if spec.is_file():
                data = json.loads(spec.read_text(encoding="utf-8"))
                if data.get("title") and data["title"] != alt:
                    errors.append(
                        f"figure {src} alt {alt!r} != spec title {data['title']!r}"
                    )
    for target in LINK.findall(prose):
        if not target.startswith("http") and not (BOOK / target).is_file():
            errors.append(f"link to {target} does not resolve")
    errors += word_checks(prose, warns)
    errors += math_checks(prose)
    return errors, warns


def main(argv):
    paths = (
        sorted(BOOK.glob("[0-9][0-9]-*.md")) + [BOOK / "README.md"]
        if "--all" in argv
        else [Path(a).resolve() for a in argv if not a.startswith("--")]
    )
    if not paths:
        print(__doc__)
        return 2
    bad = 0
    for p in paths:
        errors, warns = (check_index if p.name == "README.md" else check_article)(p)
        status = "FAIL" if errors else "OK  "
        try:
            rel = p.relative_to(ROOT)
        except ValueError:
            rel = p
        print(f"{status} {rel}")
        for e in errors:
            print(f"  ERROR {e}")
        for w in warns:
            print(f"  WARN  {w}")
        bad += bool(errors)
    print(f"{len(paths) - bad}/{len(paths)} files pass")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
