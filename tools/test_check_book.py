"""Tests for check_book.py: python3 -m unittest discover -s tools"""

import tempfile
import unittest
from pathlib import Path

import check_book


def article(**over):
    parts = {
        "head": "# DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀",
        "callout": "> 🎯 **这篇文档解决什么问题**：示例。\n>\n> 使用方式：示例。",
        "lead": "## 导读 · 先给结论\n\n"
        + "".join(f"- 结论[[{i}]](https://example.org/{i})\n" for i in range(1, 16)),
        "figs": "".join(
            f"![图 {i}](assets/02-mvcc/fig-{i:02d}.svg)\n\n" for i in range(1, 9)
        ),
        "pad": "正文。" * 7200,
        "runbook": "## 第 8 章 · Runbook：排查长事务与死锁\n\n"
        + "".join(f"- [ ] 第 {i} 步\n" for i in range(1, 9)),
        "refs": "## 参考文献\n\n"
        + "".join(
            f"[{i}] 作者. 标题 (2024) [https://example.org/{i}](https://example.org/{i})\n\n"
            for i in range(1, 16)
        ),
        "foot": "---\n\n上一篇：[DATA-01](./01-btree.md) · [目录](./README.md)",
    }
    parts.update(over)
    order = ("head", "callout", "lead", "figs", "pad", "runbook", "refs", "foot")
    return "\n\n".join(parts[k] for k in order) + "\n"


class CheckBookTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        book = Path(self.tmp.name) / "book"
        figs = Path(self.tmp.name) / "figures"
        (book / "assets" / "02-mvcc").mkdir(parents=True)
        (figs / "02-mvcc").mkdir(parents=True)
        for i in range(1, 9):
            (book / "assets" / "02-mvcc" / f"fig-{i:02d}.svg").write_text("<svg/>")
            (figs / "02-mvcc" / f"{i:02d}.json").write_text(
                f'{{"title": "图 {i}"}}', encoding="utf-8"
            )
        (book / "01-btree.md").write_text("x")
        (book / "README.md").write_text("x")
        self.book = book
        self.saved_book = check_book.BOOK
        self.saved_figs = check_book.FIGURES
        check_book.BOOK = book
        check_book.FIGURES = figs

    def tearDown(self):
        check_book.BOOK = self.saved_book
        check_book.FIGURES = self.saved_figs
        self.tmp.cleanup()

    def run_check(self, text):
        p = self.book / "02-mvcc.md"
        p.write_text(text, encoding="utf-8")
        return check_book.check_article(p)

    def test_valid_article_passes(self):
        errors, _ = self.run_check(article())
        self.assertEqual(errors, [])

    def test_all_six_stages_accepted(self):
        expected = {
            "存储引擎",
            "共识与协调",
            "数据库与多活",
            "缓存与流存储",
            "AI 数据底座",
            "索引",
        }
        self.assertEqual(check_book.STAGES, expected)
        for stage in expected:
            errors, _ = self.run_check(article(head=f"# DATA-02｜{stage}｜标题"))
            self.assertEqual(errors, [])

    def test_citation_mismatch_and_uncited_reference(self):
        lead = "## 导读\n\n- 结论[[1]](https://example.org/other)\n"
        errors, _ = self.run_check(article(lead=lead))
        self.assertTrue(any("[[1]] links to" in e for e in errors))
        self.assertTrue(any("reference [2] is never cited" in e for e in errors))

    def test_missing_and_unused_figures_and_caption_mismatch(self):
        figs = (
            "![错误标题](assets/02-mvcc/fig-01.svg)\n![图](assets/02-mvcc/fig-99.svg)\n"
        )
        errors, _ = self.run_check(article(figs=figs))
        self.assertTrue(any("!= spec title" in e for e in errors))
        self.assertTrue(any("fig-99.svg does not exist" in e for e in errors))
        self.assertTrue(any("fig-02.svg is not used" in e for e in errors))

    def test_banned_terms_ledger_and_stock_phrases(self):
        pad = "正文。" * 7200 + "我们公司的内网文档。回到主线。一本账、算账与记账。"
        errors, _ = self.run_check(article(pad=pad))
        self.assertTrue(any("我们公司" in e for e in errors))
        self.assertTrue(any("内网" in e for e in errors))
        self.assertTrue(any("回到主线" in e for e in errors))
        self.assertEqual(sum("ledger metaphor" in e for e in errors), 3)

    def test_allowed_ledger_words_pass(self):
        pad = (
            "正文。" * 7200
            + "云厂商账单里的实例费，跨机房实时对账、转账事务与核心账务账户账号。"
        )
        errors, _ = self.run_check(article(pad=pad))
        self.assertEqual(errors, [])

    def test_banned_terms_inside_code_are_ignored(self):
        errors, _ = self.run_check(article(pad="正文。" * 7200 + "\n```\n内网\n```\n"))
        self.assertEqual(errors, [])

    def test_runbook_needs_checklist(self):
        errors, _ = self.run_check(
            article(runbook="## 第 8 章 · Runbook\n\n- 只有一条\n")
        )
        self.assertTrue(any("Runbook has 0" in e for e in errors))

    def test_heading_number_must_match_file(self):
        errors, _ = self.run_check(article(head="# DATA-03｜存储引擎｜错号"))
        self.assertTrue(any("does not match file name" in e for e in errors))

    def test_inline_math_needs_backticks(self):
        pad = (
            "正文。" * 7200 + "\n\n乘积 $0.999^{10}$ 约 99%。\n\n合法 $`0.99^{100}`$。"
        )
        errors, _ = self.run_check(article(pad=pad))
        self.assertEqual(sum("inline math" in e for e in errors), 1)

    def test_inline_bold_exclamation_and_home_path(self):
        bold = "".join(f"第 {i} 句**强调**。" for i in range(4))
        pad = "正文。" * 7200 + "\n\n" + bold + "\n\n- **条目开头**可以加粗。\n\n真快！"
        pad += "\n\n```\n$ python3 /Users/someone/x/tools/arith.py\n```\n"
        errors, _ = self.run_check(article(pad=pad))
        self.assertTrue(any("4 inline bold spans" in e for e in errors))
        self.assertTrue(any("exclamation mark" in e for e in errors))
        self.assertTrue(any("absolute home path" in e for e in errors))

    def test_three_inline_bold_spans_pass(self):
        pad = (
            "正文。" * 7200 + "\n\n" + "".join(f"第 {i} 句**强调**。" for i in range(3))
        )
        errors, _ = self.run_check(article(pad=pad))
        self.assertEqual(errors, [])

    def test_thin_article(self):
        errors, _ = self.run_check(article(pad="短。"))
        self.assertTrue(any("characters, need at least" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
