"""每章一份 PowerPoint 课件（.pptx）。

用法（在仓库根目录运行）：
    python tools/make_slides.py draft 3         # 从第 3 章正文生成课件底稿 slides/ch03.md（已有则不覆盖，加 --force 覆盖）
    python tools/make_slides.py build 3         # 把 slides/ch03.md 排版成 build/课件/第03章 章名.pptx
    python tools/make_slides.py build all       # 全部章节

流程：先 draft 生成底稿，再把底稿精简成“一页一个要点”（底稿是从正文机械摘出来的，不能直接用），
最后 build。课件里的 Mermaid 图和动画截图来自 npm run figures（tools/render_figures.mjs），
没渲染时这些位置显示文字提示。底稿的写法见 slides/README.md。
"""
import math
import re
import sys

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt

from common import (BUILD, ROOT, admonition, chapter_by_num, chapter_heading, chapter_path, chapter_text, course,
                    front_matter, headings, lab_list, list_items, mermaid_blocks, mermaid_png, parse_quizzes,
                    plain, qr_png, safe_name, section, sim_png, sims_in, site_url)

SLIDES = ROOT / "slides"
FONT, MONO = "Source Han Sans SC", "Consolas"   # 思源黑体（xdd 2026-11-29 定），讲课电脑需安装
ACCENT, INK, MUTED, SOFT, LINE = "3F51B5", "263238", "78909C", "E8EAF6", "CFD8DC"
W, H = Inches(13.333), Inches(7.5)
MARGIN = Inches(0.6)
TOP = Inches(1.35)            # 内容区上边
BOTTOM = H - Inches(0.55)     # 内容区下边（页脚之上）


# ======================================================================
# 一、从正文生成底稿
# ======================================================================

def first_sentence(text, limit=45):
    text = plain(text).replace("**", "")
    s = re.split(r"(?<=[。！？；])", text)[0].strip()
    return s if len(s) <= limit else s[:limit - 1] + "……"


def blocks_of(body):
    """把一段正文拆成段落、列表、表格、代码、提示框等块：[(类型, 文本), ...]"""
    out, lines, i = [], body.split("\n"), 0
    while i < len(lines):
        line = lines[i]
        if not line.strip() or line.startswith("#"):
            i += 1
        elif line.startswith("```"):
            j = i + 1
            while j < len(lines) and not lines[j].startswith("```"):
                j += 1
            out.append(("mermaid" if line.strip() == "```mermaid" else "code", "\n".join(lines[i + 1:j])))
            i = j + 1
        elif line.strip() in ("\\[", "$$"):
            end = "\\]" if line.strip() == "\\[" else "$$"
            j = i + 1
            while j < len(lines) and lines[j].strip() != end:
                j += 1
            out.append(("math", "\n".join(lines[i + 1:j])))
            i = j + 1
        elif re.match(r"^(!!!|\?\?\?)", line):
            j = i + 1
            while j < len(lines) and (lines[j].startswith("    ") or not lines[j].strip()):
                j += 1
            out.append(("admonition", "\n".join(lines[i:j])))
            i = j
        else:
            j = i
            while j < len(lines) and lines[j].strip() and not lines[j].startswith(("```", "!!!", "???", "#")):
                j += 1
            chunk = "\n".join(lines[i:j])
            if chunk.startswith("|"):
                out.append(("table", chunk))
            elif re.match(r"^(?:[-*]|\d+\.) ", chunk):
                out.append(("list", chunk))
            elif chunk.startswith("<iframe"):
                out.append(("sim", chunk))
            elif chunk.startswith("<") or chunk.startswith("{"):
                pass
            elif "{ .sim-caption }" not in chunk:
                out.append(("para", " ".join(l.strip() for l in chunk.split("\n"))))
            i = j
    return out


def draft_slide(title, body, mermaid_index):
    """正文的一个小节 → 底稿里的一页或几页"""
    bullets, notes, extras, tables = [], [], [], []
    for kind, text in blocks_of(body):
        if kind == "para" and re.match(r"^!\[[^\]]*\]\([^)]+\)$", text.strip()):
            extras.append(text.strip())
        elif kind == "para":
            bullets.append(first_sentence(text))
            notes.append(plain(text).replace("**", ""))
        elif kind == "list":
            bullets += [first_sentence(x, 50) for x in list_items(text)][:6]
        elif kind == "table" and text.count("\n") <= 9:
            tables.append(text)
        elif kind == "sim":
            extras += [f"!sim {name}" for name, _ in sims_in(text)]
        elif kind == "mermaid":
            extras.append(f"!mermaid {mermaid_index[text]}")
        elif kind == "admonition" and re.match(r'^!!! cert', text):
            bullets.append("证书考点：" + first_sentence(text.split("\n", 1)[1] if "\n" in text else "", 40))
    pages = []
    note = "\n::: notes\n" + "\n".join(notes)[:800] + "\n:::\n" if notes else ""
    if bullets or extras:
        pages.append(f"## {title}\n\n" + "\n".join(f"- {b}" for b in bullets[:6]) +
                     ("\n\n" + "\n".join(extras[:1]) if extras else "") + "\n" + note)
    for x in extras[1:]:
        pages.append(f"## {title}\n\n{x}\n")
    for t in tables:
        pages.append(f"## {title}\n\n{t}\n")
    return pages


def draft(num, force=False):
    c = course()
    ch = chapter_by_num(num, c)
    text = chapter_text(ch)
    path = SLIDES / f"ch{num:02d}.md"
    if path.exists() and not force:
        print(f"{path.relative_to(ROOT)} 已存在，没有覆盖（要重新生成请加 --force）")
        return
    mermaid_index = {code.rstrip("\n"): i for i, code in enumerate(mermaid_blocks(text), 1)}
    out = [f"---\nchapter: {num}\n---\n",
           "<!-- 课件底稿，由 python tools/make_slides.py draft 从正文机械摘出，请精简后再 build：\n"
           "     一页一个要点，每页 3–6 条，每条不超过 30 字；讲解的话写进 ::: notes（演讲者备注）。写法见 slides/README.md -->\n"]
    goals = [plain(x) for x in list_items(section(text, "学习目标"))]
    out.append("## 学习目标\n\n" + "\n".join(f"- {g}" for g in goals) + "\n")
    lab_title = c["lab_section"]
    for title, body in headings(text, 2):
        if title in ("学习目标", "参考文献", "课后练习"):
            continue
        if title == "情景导入":
            out += draft_slide("情景导入", body, mermaid_index)
        elif title == lab_title:
            out.append(f"# {lab_title}\n")
            overview = admonition(body, "abstract")
            if overview:
                table = "\n".join(l for l in overview[0][1].split("\n") if l.startswith("|"))
                out.append(f"## {c['lab_word']}总览\n\n{table}\n")
            for no, name, goals in lab_list(body, c["lab_word"]):
                out.append(f"## {c['lab_word']} {no} {name}\n\n" + "\n".join(f"- {g}" for g in goals) + "\n")
        elif title == "本章小结":
            items = [first_sentence(x, 60) for x in list_items(body)]
            out.append("## 本章小结\n\n" + "\n".join(f"- {x}" for x in items) + "\n")
            for code in mermaid_blocks(body):
                out.append(f"## 知识导图\n\n!mermaid {mermaid_index[code.rstrip(chr(10))]}\n")
            nxt = re.search(r"\*\*下一章预告\*\*\n\n(.+)", body)
            if nxt:
                out.append("## 下一章预告\n\n- " + first_sentence(nxt.group(1), 80) + "\n")
        else:
            subs = headings(body, 3)
            if subs:
                out.append(f"# {title}\n")
                intro = body.split("\n### ", 1)[0]
                if intro.strip():
                    out += draft_slide(title, intro, mermaid_index)
                for sub, sbody in subs:
                    out += draft_slide(sub, sbody, mermaid_index)
            else:
                out += draft_slide(title, body, mermaid_index)
    quizzes = [i for i, q in enumerate(parse_quizzes(text), 1) if q["kind"] in ("单选", "判断")][:3]
    out += [f"## 课堂练习\n\n!quiz {i}\n" for i in quizzes]
    SLIDES.mkdir(exist_ok=True)
    path.write_text("\n".join(out), encoding="utf-8")
    print(f"已生成底稿 {path.relative_to(ROOT)}（{sum(1 for x in out if x.startswith('## '))} 页），请精简后运行 build")


# ======================================================================
# 二、解析底稿
# ======================================================================

TYPE_RE = re.compile(r"\s*\{\.([a-z][\w-]*)\}\s*$")


def parse_deck(src):
    """底稿 → [{kind: section/content, type, title, items: [(类型, 内容)], notes}]

    页面类型写在标题末尾，例如 “## 情景导入 {.story}”；不写时按内容自动排版。
    """
    meta, body = front_matter(src)
    body = re.sub(r"<!--.*?-->", "", body, flags=re.S)
    slides, cur, lines, i = [], None, body.split("\n"), 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("# ") or line.startswith("## "):
            title = line.split(" ", 1)[1].strip()
            m = TYPE_RE.search(title)
            cur = {"kind": "section" if line.startswith("# ") else "content", "title": TYPE_RE.sub("", title),
                   "type": m.group(1) if m else "", "items": [], "notes": "", "goals": []}
            slides.append(cur)
            i += 1
            continue
        if cur is None or not line.strip():
            i += 1
            continue
        if line.strip() == "::: notes":
            j = i + 1
            while j < len(lines) and lines[j].strip() != ":::":
                j += 1
            cur["notes"] += "\n".join(lines[i + 1:j]).strip() + "\n"
            i = j + 1
        elif line.startswith("```"):
            j = i + 1
            while j < len(lines) and not lines[j].startswith("```"):
                j += 1
            kind = "mermaid-code" if line.strip() == "```mermaid" else "code"
            cur["items"].append((kind, "\n".join(lines[i + 1:j])))
            i = j + 1
        elif line.startswith("|") and line.strip() != "|||":
            j = i
            while j < len(lines) and lines[j].startswith("|"):
                j += 1
            cur["items"].append(("table", lines[i:j]))
            i = j
        else:
            m = re.match(r"^( *)(?:[-*]|\d+\.) +(.*)$", line)
            g = re.match(r"^@(?:目标|goal)\s*[:：]?\s*([\d ,，、]+)$", line.strip())
            if g:   # 目标对齐：活动、练习、实验页写 “@目标 1,3”
                cur["goals"] += [int(x) for x in re.findall(r"\d+", g.group(1))]
            elif m:
                cur["items"].append(("bullet", (len(m.group(1)) // 2, m.group(2))))
            elif re.match(r"^!(sim|mermaid|quiz|ideology) +(\S+)", line):
                k, v = re.match(r"^!(sim|mermaid|quiz|ideology) +(\S+)", line).groups()
                cur["items"].append((k, v))
            elif re.match(r"^!\[([^\]]*)\]\(([^)]+)\)", line):
                cur["items"].append(("image", re.match(r"^!\[([^\]]*)\]\(([^)]+)\)", line).groups()))
            elif line.strip() == "|||":
                cur["items"].append(("split", None))
            elif line.startswith("### "):
                cur["items"].append(("h3", line[4:].strip()))
            elif line.startswith("> "):
                cur["items"].append(("quote", line[2:].strip()))
            else:
                cur["items"].append(("para", line.strip()))
            i += 1
    return meta, slides


# ======================================================================
# 三、主题与基础排版
# ======================================================================
# 系列统一层：版面网格、字体、页眉页脚、页面类型都相同；
# 课程特色层：course.yml 里 slides: 一节给出课程群（决定主题色）、贯穿案例、封面插画、终端提示符。

FAMILIES = {  # 课程群 → (主色, 浅色, 深色)
    "基础": ("2563EB", "DBEAFE", "1E3A8A"),
    "系统": ("15803D", "DCFCE7", "14532D"),
    "数据": ("EA580C", "FFEDD5", "7C2D12"),
    "模型": ("4338CA", "E0E7FF", "312E81"),
    "应用": ("DB2777", "FCE7F3", "831843"),
}
DARK = "1E2A5A"
GREY_BG, GOOD_BG, GOOD, BAD_BG, BAD = "F3F5F7", "ECFDF5", "047857", "FEF2F2", "B91C1C"
HL_COLORS = ["FDE68A", "BFDBFE", "BBF7D0", "FBCFE8", "DDD6FE", "FED7AA"]
ASSETS = ROOT / "tools" / "assets"
FS = 1.0
BODY_MIN_PT, NOTE_MIN_PT = 18, 15


def eff(px):
    """字号阶梯：小字放大（投影看得清），大字收敛（不显得粗笨）。输入设计稿像素字号，返回实际像素字号"""
    return px * 1.2 if px <= 20 else 24 + (px - 20) * 0.7


def inv_eff(px):
    return px / 1.2 if px <= 24 else 20 + (px - 24) / 0.7


ICON_DIR = ASSETS / "icons"   # Tabler Icons（MIT），白底透明 PNG，生成时按主题色上色
# 关键词 → 图标（先匹配长词）。要指定图标，在要点开头写 :图标名:，例如 “- :lock: 最小权限”
ICON_WORDS = sorted({
    "目标": "target", "说出": "message-circle", "描述": "messages", "解释": "bulb", "计算": "calculator",
    "实现": "code", "比较": "scale", "读懂": "eye", "会用": "tool", "使用": "tool", "设计": "pencil", "列举": "list-numbers",
    "分析": "chart-bar", "树立": "flag", "识别": "zoom-in", "说明": "info-circle",
    "评论": "messages", "好评": "mood-smile", "差评": "mood-sad", "数据集": "database", "数据": "database",
    "标注": "tag", "标签": "tags", "清洗": "filter", "分词": "abc", "向量": "grid-dots", "TF-IDF": "grid-dots",
    "训练": "brain", "模型": "brain", "评估": "clipboard-check", "评价": "clipboard-check", "测试": "flask",
    "上线": "rocket", "规则": "list-check", "机器学习": "robot", "监督": "school", "大模型": "sparkles",
    "提示词": "message-circle", "零样本": "sparkles", "少样本": "list-numbers", "词典": "book-2", "否定": "ban",
    "程度": "trending-up", "反讽": "mood-empty", "隐式": "eye-off", "领域": "world", "准确率": "target",
    "精确率": "zoom-in", "召回率": "search", "F1": "scale", "阈值": "adjustments", "混淆矩阵": "table",
    "交叉验证": "repeat", "错误分析": "search", "基线": "ruler-measure", "类别不平衡": "scale", "不平衡": "scale",
    "过拟合": "trending-down", "概率": "percentage", "权重": "scale", "朴素贝叶斯": "math-function",
    "逻辑回归": "chart-line", "支持向量机": "chart-arrows-vertical", "Sigmoid": "chart-line",
    "垃圾": "trash", "新闻": "news", "邮件": "mail", "疾病": "stethoscope", "营销": "speakerphone", "外卖": "truck",
    "网页": "world-www", "小工具": "tools", "速度": "bolt", "可解释": "bulb", "效果": "trophy", "多标签": "tags",
    "二分类": "arrows-split", "多分类": "layout-grid", "分类": "category", "情感": "mood-smile", "文本": "file-text",
    "方面": "layout-grid", "JSON": "braces", "格式": "braces", "角色": "user", "任务": "checklist", "流程": "route",
    "用户": "user", "组员": "users", "组": "users", "账号": "id-badge-2", "密码": "password", "口令": "password",
    "权限": "lock", "钥匙": "key", "root": "crown", "sudo": "shield-lock", "管理员": "crown", "文件": "file",
    "目录": "folder", "共享": "folder-share", "删除": "trash", "锁定": "lock", "安全": "shield-check", "服务器": "server",
    "GPU": "cpu", "终端": "terminal-2", "命令": "terminal-2", "Shell": "terminal-2", "执行": "player-play",
    "运行": "player-play", "读": "eye", "写": "pencil", "进入": "door-enter", "列出": "list-numbers", "默认": "settings",
    "umask": "settings", "SUID": "id", "SGID": "hierarchy-2", "粘滞": "lock-access", "继承": "hierarchy-2", "日志": "notes",
    "Python": "brand-python", "安装": "package", "虚拟环境": "box", "最小": "shield", "多用户": "users-group",
    "配置文件": "file-code", "配置": "settings", "管理": "settings", "修改": "edit", "特殊": "star", "AI": "sparkles",
    "实验": "flask", "拓展": "rocket", "必做": "checklist", "选做": "flask-2", "前沿": "rocket", "小结": "list-check",
    "练习": "pencil", "时间": "clock", "分钟": "clock", "历史": "history", "年": "calendar", "UID": "id",
    "家目录": "home", "登录": "login", "切换": "switch-horizontal", "加入": "user-plus", "移出": "user-minus",
    "信息": "info-circle", "加密": "lock", "人人": "users-group", "其他人": "users", "属主": "user", "属组": "users",
    "777": "alert-triangle", "重新登录": "refresh", "确认": "circle-check", "识别率": "target",
}.items(), key=lambda kv: -len(kv[0]))
ICON_RE = re.compile(r"^:([a-z0-9-]+):\s*")
GENERIC = ["bulb", "target", "star", "flag", "bolt", "puzzle"]


def icon_png(name, color):
    """把图标按颜色上色，返回 PNG 路径；没有这个图标返回 None"""
    src = ICON_DIR / f"{name}.png"
    if not name or not src.exists():
        return None
    out = BUILD / "figures/icons" / f"{name}-{color}.png"
    if not out.exists():
        from PIL import Image
        alpha = Image.open(src).convert("RGBA").split()[-1]
        im = Image.new("RGBA", alpha.size, "#" + color)
        im.putalpha(alpha)
        out.parent.mkdir(parents=True, exist_ok=True)
        im.save(out)
    return out


def pick_icon(text, default=None):
    """要点开头写了 :图标名: 就用它，否则按关键词猜"""
    m = ICON_RE.match(text or "")
    if m:
        return m.group(1)
    t = re.sub(r"\*\*|`", "", text or "")
    for k, n in ICON_WORDS:
        if k in t:
            return n
    return default


def no_style(shape):
    """去掉形状自带的主题样式（否则 LibreOffice、WPS 会加阴影和描边）"""
    st = shape._element.find(qn("p:style"))
    if st is not None:
        shape._element.remove(st)
    return shape


def apply_theme(c):
    """按 course.yml 的 slides: 设置主题色（改写模块里的颜色常量）"""
    global ACCENT, SOFT, DARK
    cfg = c.get("slides") or {}
    a, l, d = FAMILIES.get(cfg.get("family", ""), ("3F51B5", "E8EAF6", "1A237E"))
    ACCENT, SOFT, DARK = cfg.get("color", a), cfg.get("light", l), cfg.get("dark", d)
    return cfg


def P(px):
    """以 1280×720 的画布像素为单位（和网页效果图同一套尺寸）"""
    return Emu(int(px * 9525))


def rgb(h):
    return RGBColor.from_string(h)


def style_run(run, size, color=INK, bold=False, mono=False):
    f = run.font
    f.size, f.bold, f.color.rgb = Pt(size), bold, rgb(color)
    f.name = MONO if mono else FONT
    rpr = run._r.get_or_add_rPr()
    for tag in ("a:ea", "a:cs"):
        el = rpr.find(qn(tag))
        if el is None:
            el = rpr.makeelement(qn(tag), {})
            rpr.append(el)
        el.set("typeface", FONT)


def highlight_run(run, color):
    """文字底色（PowerPoint 2019+、WPS、LibreOffice 都认）"""
    rpr = run._r.get_or_add_rPr()
    hl = rpr.makeelement(qn("a:highlight"), {})
    clr = hl.makeelement(qn("a:srgbClr"), {"val": color})
    hl.append(clr)
    # a:highlight 要排在 a:latin 等字体元素前面
    first = rpr.find(qn("a:latin"))
    if first is not None:
        first.addprevious(hl)
    else:
        rpr.append(hl)


def add_rich(paragraph, text, size, color=INK, bold=False, strong=None):
    """支持 **加粗**（加粗并用强调色）和 `代码`；strong 指定加粗部分的颜色"""
    for part in re.split(r"(\*\*[^*\v]+\*\*|`[^`\v]+`|\v)", plain_keep(text)):
        if not part:
            continue
        if part == "\v":
            paragraph.add_line_break()
            continue
        run = paragraph.add_run()
        if part.startswith("**"):
            run.text = part[2:-2]
            style_run(run, size, strong or ACCENT, True)
        elif part.startswith("`"):
            run.text = part[1:-1]
            style_run(run, size, color, bold, mono=True)
        else:
            run.text = part
            style_run(run, size, color, bold)


def plain_keep(s):
    """去掉链接等标记，但保留 **加粗** 和 `代码`"""
    s = ICON_RE.sub("", s)
    s = re.sub(r'<sup class="cite">.*?</sup>', "", s)
    s = re.sub(r"\[([^\]]+)\]\([^)]*\)(\{[^}]*\})?", r"\1", s)
    s = re.sub(r"\{ *[.#:a-z][^}]*\}", "", s)
    s = "".join(part if part.startswith("`") else re.sub(r"<[^>]+>", "", part)   # 代码里的 <class 'int'> 要保留
                for part in re.split(r"(`[^`]*`)", s))
    return s.replace("&lt;", "<").replace("&gt;", ">")  # 想在页面上显示尖括号时写 &lt; &gt;


def text_width(s):
    """估算显示宽度（以汉字为 1）"""
    s = re.sub(r"\*\*|`", "", plain_keep(s))
    return sum(1 if ord(ch) > 0x2E80 else 0.55 for ch in s)


def char_w(ch):
    """单个字符的显示宽度（汉字和全角标点为 1）"""
    return 1 if ord(ch) > 0x2E80 else 0.55


BREAK_AFTER = "，。、；：！？）」』”,.;:!?) "


def word_bounds(plain_text):
    """可以断行的位置（在第 i 个字符之前）：用 jieba 分词，避免把一个词拆到两行；没装 jieba 时每个字之间都可以断"""
    try:
        import jieba
        jieba.setLogLevel(60)
        pos, out = 0, set()
        for w in jieba.cut(plain_text):
            pos += len(w)
            out.add(pos)
        return out
    except ImportError:
        return set(range(len(plain_text) + 1))


def balance(text, width_px, size_px, min_last=3):
    """避免“一个字占一行”：估算会折成几行，最后一行太短（或刚好卡在一行边缘）时，在接近等分的词边界手动断行（\v 表示行内换行）。

    不在 `代码` 里、不在英文单词中间、不在词语中间断；每段比一行能放的字少一点，保证不会再被自动折行。"""
    if not text or "\v" in text or size_px <= 0:
        return text
    real = width_px / size_px * 0.97          # 估计每行实际能放的字数
    cap = real * 0.92                          # 手动断行时每段的上限
    total = sum(char_w(c) for c in re.sub(r"\*\*|`", "", text)) + 0.08 * sum(len(m) for m in re.findall(r"`([^`]*)`", text))
    if total <= real * 0.9 or cap < 2:
        return text
    n = max(2, math.ceil(total / real))
    last = total - (n - 1) * real
    if total <= real * 0.9 or (n >= 2 and total > real and last >= max(min_last, real * 0.3)):
        return text
    n = max(n, math.ceil(total / cap))
    # 去掉 ** 后的纯文本，记录每个字符在原文中的位置、是否在代码里
    plain, idx, incode = [], [], []
    i, code = 0, False
    while i < len(text):
        if text.startswith("**", i) and not code:
            i += 2
            continue
        if text[i] == "`":
            code = not code
            i += 1
            continue
        plain.append(text[i]); idx.append(i); incode.append(code)
        i += 1
    ps = "".join(plain)
    bounds = word_bounds(ps)
    cands, acc = [], 0.0
    for j, ch in enumerate(plain):
        acc += char_w(ch) + (0.08 if incode[j] else 0)     # 等宽字体的英文更宽一点
        k = j + 1
        if k >= len(plain):
            break
        nxt = plain[k]
        if incode[j] and incode[k]:
            continue
        if ch.isascii() and nxt.isascii() and ch != " " and nxt != " ":
            continue                                   # 英文、数字、命令连在一起的部分只在空格处断
        if nxt in BREAK_AFTER:
            continue
        if not (ch.isascii() or nxt.isascii()) and k not in bounds and ch not in BREAK_AFTER:
            continue
        cands.append((acc, k, ch in BREAK_AFTER))
    cuts, start_w = [], 0.0
    target = total / n
    for m in range(1, n):
        goal = target * m
        best = None
        for w_, k, punct in cands:
            if w_ <= start_w or w_ - start_w > cap:
                continue
            score = abs(w_ - goal) - (1.5 if punct else 0)
            if best is None or score < best[0]:
                best = (score, k, w_)
        if best is None:
            return text
        cuts.append(best[1])
        start_w = best[2]
    if total - start_w > cap:
        return text
    # 把纯文本位置换回原文位置，在原文中插入 \v（若落在 ** 之内，要先闭合再重开）
    out, prev = [], 0
    for k in cuts:
        pos = idx[k]
        while True:                                    # 断点前紧挨着的开头标记（` 或 **）跟到下一行
            if pos >= 1 and text[pos - 1] == "`" and text[:pos - 1].count("`") % 2 == 0:
                pos -= 1
            elif pos >= 2 and text[pos - 2:pos] == "**" and text[:pos - 2].count("**") % 2 == 0:
                pos -= 2
            else:
                break
        out.append(text[prev:pos].rstrip(" "))
        prev = pos
    out.append(text[prev:].lstrip(" "))
    fixed = []
    for seg in out:
        if fixed and fixed[-1].count("**") % 2 == 1:
            if fixed[-1].endswith("**"):          # 断点正好在加粗开头：把开头标记移到下一段
                fixed[-1] = fixed[-1][:-2]
            else:
                fixed[-1] += "**"
            seg = "**" + seg
        fixed.append(seg)
    return "\v".join(fixed)


def fit_size(lines, width, height, biggest=24, smallest=18):
    """找一个让全部文字放得下的字号（磅）。lines: [(缩进层级, 文本)]"""
    for size in range(biggest, smallest - 1, -1):
        per_line = (width / 12700 - 20) / size          # 每行能放多少个汉字（EMU → 磅）
        rows = sum(max(1, math.ceil(text_width(t) / max(per_line - lv * 2, 4))) for lv, t in lines)
        need = rows * size * 1.35 + len(lines) * size * 0.45
        if need <= height / 12700:
            return size
    return smallest


def text_need(lines, width, size):
    """按 fit_size 的估算方法，算出一组文字在给定字号下要多高（磅）"""
    per_line = (width / 12700 - 20) / size
    rows = sum(max(1, math.ceil(text_width(t) / max(per_line - lv * 2, 4))) for lv, t in lines)
    return (rows * size * 1.35 + len(lines) * size * 0.45) * 1.25


def fit_px(texts, w, h, biggest, smallest=12, gap=0.5):
    """fit_size 的像素版：返回字号（像素）"""
    floor = BODY_MIN_PT if smallest >= 15 else NOTE_MIN_PT   # 正文最小 18pt，卡片说明/图注最小 15pt（xdd 2026-11-29）
    lo = max(int(eff(smallest) * 0.75), floor)
    return inv_eff(fit_size([(0, t) for t in texts], P(w), P(h), max(int(eff(biggest) * 0.75), lo), lo) / 0.75)


def textbox(slide, x, y, w, h, lines, size=None, color=INK, bullets=True, anchor=MSO_ANCHOR.TOP):
    size = size or fit_size(lines, w, h)
    tf = slide.shapes.add_textbox(x, y, w, h).text_frame
    tf.word_wrap, tf.vertical_anchor = True, anchor
    tf.margin_left = tf.margin_right = Inches(0.05)
    for k, (lv, text) in enumerate(lines):
        p = tf.paragraphs[0] if k == 0 else tf.add_paragraph()
        p.space_after = Pt(size * 0.45)
        p.line_spacing = 1.15
        p.alignment = PP_ALIGN.LEFT
        if bullets:                                    # 悬挂缩进：折行后和第一行文字对齐
            pPr = p._p.get_or_add_pPr()
            hang = int(Pt(size * (0.6 if lv == 0 else 0.9) * 1.25))
            pPr.set("marL", str(hang + int(Pt(size * 1.6 * lv))))
            pPr.set("indent", str(-hang))
            mark = "■ " if lv == 0 else "– "
            r = p.add_run()
            r.text = mark
            style_run(r, size * (0.6 if lv == 0 else 0.9), ACCENT if lv == 0 else MUTED)
        indent = (1.6 * lv + (0.8 if bullets else 0)) * (size / 0.75)
        add_rich(p, balance(plain_keep(text), w / 9525 - 10 - indent, (size - 2 * lv) / 0.75), size - 2 * lv, color)
    return tf


def box(slide, x, y, w, h):
    """自动换行的文本框（不换行的文本框在 WPS、LibreOffice 里会被居中）"""
    tf = slide.shapes.add_textbox(x, y, w, h).text_frame
    tf.word_wrap = True
    return tf


def txt(slide, x, y, w, h, text, size, color=INK, bold=False, align="l", anchor="t", strong=None, spacing=1.15):
    """像素坐标的文本框；text 可以含换行；size 为像素字号"""
    tf = box(slide, P(x), P(y), P(w), P(h))
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    tf.vertical_anchor = {"t": MSO_ANCHOR.TOP, "m": MSO_ANCHOR.MIDDLE, "b": MSO_ANCHOR.BOTTOM}[anchor]
    for k, line in enumerate(text.split("\n")):
        p = tf.paragraphs[0] if k == 0 else tf.add_paragraph()
        p.alignment = {"l": PP_ALIGN.LEFT, "c": PP_ALIGN.CENTER, "r": PP_ALIGN.RIGHT}[align]
        p.line_spacing = spacing
        add_rich(p, balance(plain_keep(line), w, eff(size)), eff(size) * 0.75, color, bold, strong)
    return tf


def rect(slide, x, y, w, h, fill, line=None):
    s = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, x, y, w, h)
    s.fill.solid()
    s.fill.fore_color.rgb = rgb(fill)
    if line:
        s.line.color.rgb = rgb(line)
    else:
        s.line.fill.background()
    return no_style(s)


def rr(slide, x, y, w, h, fill, radius=14, line=None, width=None, shape=MSO_SHAPE.ROUNDED_RECTANGLE):
    """像素坐标的圆角矩形"""
    s = slide.shapes.add_shape(shape, P(x), P(y), P(w), P(h))
    if fill:
        s.fill.solid()
        s.fill.fore_color.rgb = rgb(fill)
    else:
        s.fill.background()
    if line:
        s.line.color.rgb = rgb(line)
        s.line.width = Pt(width or 1)
    else:
        s.line.fill.background()
    no_style(s)
    if shape == MSO_SHAPE.ROUNDED_RECTANGLE:
        s.adjustments[0] = min(0.5, radius / max(1, min(w, h)))
    s.text_frame.text = ""
    return s


def circle(slide, x, y, d, fill, text="", size=20, color="FFFFFF"):
    s = rr(slide, x, y, d, d, fill, shape=MSO_SHAPE.OVAL)
    if text:
        tf = s.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER
        add_rich(p, text, eff(size) * 0.75, color, True)
    return s


def icon(slide, name, x, y, size, color):
    p = icon_png(name, color)
    if p:
        slide.shapes.add_picture(str(p), P(x), P(y), P(size), P(size))
    return p


def badge(slide, name, x, y, d, bg, fg="FFFFFF", fallback=""):
    """圆形底色 + 图标；没有图标时显示 fallback 文字（通常是序号）"""
    if name and icon_png(name, fg):
        circle(slide, x, y, d, bg)
        icon(slide, name, x + d * 0.22, y + d * 0.22, d * 0.56, fg)
    else:
        circle(slide, x, y, d, bg, fallback, d * 0.42, fg)


def trimmed(path):
    """裁掉截图四周的白边，返回新图片路径"""
    from PIL import Image, ImageChops
    im = Image.open(path).convert("RGB")
    bbox = ImageChops.difference(im, Image.new("RGB", im.size, "white")).getbbox()
    if not bbox or bbox == (0, 0) + im.size:
        return path
    pad = 16
    bbox = (max(bbox[0] - pad, 0), max(bbox[1] - pad, 0), min(bbox[2] + pad, im.width), min(bbox[3] + pad, im.height))
    out = BUILD / "figures/trimmed" / path.name
    out.parent.mkdir(parents=True, exist_ok=True)
    im.crop(bbox).save(out)
    return out


def picture(slide, path, x, y, w, h, trim=True, cover=False):
    """在 (x, y, w, h) 框内按比例放图，居中（先裁白边）；cover=True 时铺满并裁掉多余部分"""
    from PIL import Image
    path = trimmed(path) if trim else path
    iw, ih = Image.open(path).size
    if cover:
        pic = slide.shapes.add_picture(str(path), x, y, w, h)
        r_box, r_img = w / h, iw / ih
        if r_img > r_box:      # 图更宽：裁左右
            cut = (1 - r_box / r_img) / 2
            pic.crop_left = pic.crop_right = cut
        else:
            cut = (1 - r_img / r_box) / 2
            pic.crop_top = pic.crop_bottom = cut
        return pic
    scale = min(w / iw, h / ih)
    pw, ph = int(iw * scale), int(ih * scale)
    return slide.shapes.add_picture(str(path), x + (w - pw) // 2, y + (h - ph) // 2, pw, ph)


def placeholder(slide, x, y, w, h, text):
    s = rect(slide, x, y, w, h, "F5F7FA", LINE)
    tf = s.text_frame
    tf.word_wrap = True
    p = tf.paragraphs[0]
    p.alignment = PP_ALIGN.CENTER
    add_rich(p, text, 16, MUTED)


def load_ideology(num):
    """slides/ideology.yml：课程思政 · 思维工具微课清单，返回本章的条目"""
    f = SLIDES / "ideology.yml"
    if not f.exists():
        return []
    import yaml
    return [e for e in (yaml.safe_load(f.read_text(encoding="utf-8")) or []) if int(e.get("chapter", 0)) == num]


def video_minutes(d):
    m = re.match(r"^(\d+):(\d+)$", str(d or ""))
    return int(m.group(1)) + int(m.group(2)) / 60 if m else 5


def split_speaker(text):
    m = re.match(r"^\*{0,2}([^：:*]{1,6})\*{0,2}[：:]\s*(.+)$", text)
    return (m.group(1), m.group(2)) if m else ("", text)


def prompt_of(cfg):
    return cfg.get("prompt", "$")


def strip_md(s):
    return re.sub(r"\*\*|`", "", plain_keep(s))


# ======================================================================
# 四、页面
# ======================================================================

class Deck:
    def __init__(self, c, ch, meta=None):
        self.c, self.ch, self.meta = c, ch, meta or {}
        self.cfg = apply_theme(c)
        self.text = chapter_text(ch)
        self.mermaids = mermaid_blocks(self.text)
        self.quizzes = parse_quizzes(self.text)
        self.prs = Presentation()
        self.prs.slide_width, self.prs.slide_height = W, H
        self.blank = self.prs.slide_layouts[6]
        self.page = 0
        self.missing = set()
        self.page_boxes = []           # 页码框，最后统一写“n / 总页数”
        self.sections = []             # [(编号, 名称)]
        self.cur_section = ""
        self.logo = ASSETS / "studio-logo.png"
        self.ideology = load_ideology(ch["num"])   # 本章的课程思政微课
        self.ideology_done = set()

    # ---------- 素材 ----------
    def asset(self, name):
        """在 slides/images/ 下找图片（png/jpg）"""
        if not name:
            return None
        for p in (SLIDES / name, SLIDES / "images" / name, ROOT / name):
            if p.exists() and p.is_file():
                return p
        for ext in (".png", ".jpg", ".jpeg", ".webp"):
            p = SLIDES / "images" / (name + ext)
            if p.exists():
                return p
        return None

    def image_path(self, src):
        for p in ((chapter_path(self.ch).parent / src), SLIDES / src, ROOT / src):
            p = p.resolve()
            if p.exists():
                return p
        return None

    # ---------- 公共部件 ----------
    def new(self, footer=True, dark=False):
        s = self.prs.slides.add_slide(self.blank)
        self.page += 1
        if footer:
            muted = "C9D1E6" if dark else "90A4AE"
            if not dark:
                line = s.shapes.add_connector(1, P(56), P(684), P(1224), P(684))
                no_style(line)
                line.line.color.rgb = rgb("ECEFF1")
                line.line.width = Pt(1)
            if self.logo.exists():
                s.shapes.add_picture(str(self.logo), P(56), P(692), P(18), P(18))
            txt(s, 82, 692, 800, 20, f"{self.c['title']} · 第 {self.ch['num']} 章", 14, muted, anchor="m")
            tf = txt(s, 1024, 692, 200, 20, str(self.page), 14, "FFFFFF" if dark else ACCENT, True, align="r", anchor="m")
            self.page_boxes.append((tf, self.page, dark))
        return s

    def finish_page_numbers(self):
        for tf, n, dark in self.page_boxes:
            p = tf.paragraphs[0]
            for r in list(p.runs):
                r._r.getparent().remove(r._r)
            add_rich(p, f"**{n}**", 10.5, "C9D1E6" if dark else "90A4AE", strong="FFFFFF" if dark else ACCENT)
            add_rich(p, f" / {self.page}", 10.5, "C9D1E6" if dark else "90A4AE")

    def notes(self, slide, text):
        if text.strip():
            slide.notes_slide.notes_text_frame.text = plain(text.strip()).replace("**", "")

    def header(self, s, title, tag=None):
        tag = self.cur_section if tag is None else tag
        x = 56
        if tag:
            w = 18 + text_width(tag) * 15
            pill = rr(s, x, 46, w, 30, ACCENT, radius=15)
            tf = pill.text_frame
            tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
            tf.vertical_anchor = MSO_ANCHOR.MIDDLE
            p = tf.paragraphs[0]
            p.alignment = PP_ALIGN.CENTER
            add_rich(p, tag, 11.5, "FFFFFF", True)
            x += w + 14
        size = 34 if text_width(title) < 26 else 28 if text_width(title) < 34 else 24
        txt(s, x, 36, 1224 - x, 50, title, size, "1F2933", True, anchor="m")

    # ---------- 封面 ----------
    def title_slide(self):
        s = self.new(footer=False)
        h = self.ch
        rect(s, 0, 0, W, H, SOFT)
        cover = self.asset(self.meta.get("cover") or f"ch{h['num']:02d}-cover")
        if cover:
            picture(s, cover, P(560), 0, P(720), P(720), trim=False, cover=True)
            txt(s, 1100, 18, 160, 20, "插画：AI 生成", 11, "9E9E9E", align="r")
        else:
            self.missing.add("封面插画")
            txt(s, 600, 330, 640, 60, f"封面插画\n（放到 slides/images/ch{h['num']:02d}-cover.png）", 20, MUTED, align="c")
        rect(s, 0, 0, P(560), H, ACCENT)
        txt(s, 64, 100, 460, 30, f"《{self.c['title']}》", 22, "FFFFFF")
        txt(s, 64, 200, 460, 40, f"第 {h['num']} 章", 30, "FFFFFF")
        tw = text_width(h["title"])
        size = 52 if tw <= 6 else min(52, 430 / FS / (tw / 2)) if tw <= 14 else 38
        ttl = h["title"]
        if "：" in ttl and tw > 10:  # 长标题在冒号后换行，避免从词中间断开
            a, b = ttl.split("：", 1)
            ttl = a + "：\n" + b
            size = min(52, 430 / FS / max(text_width(a) + 1, text_width(b))) if max(text_width(a) + 1, text_width(b)) <= 14 else 38
        txt(s, 64, 250, 460, 200, ttl, size, "FFFFFF", True, spacing=1.1)
        info = f"理论 {h['theory']} 学时" + (f" · 实验 {h['lab']} 学时" if h.get("lab") else "")
        txt(s, 64, 470, 460, 30, info, 18, "FFFFFF")
        if self.logo.exists():
            s.shapes.add_picture(str(self.logo), P(64), P(636), P(36), P(36))
        txt(s, 112, 634, 420, 40, "OUGZ AI STUDIO\n" + self.c.get("series", "人工智能技术应用专业 · 系列课件"), 12, "FFFFFF", spacing=1.2)
        case = self.meta.get("case") or self.cfg.get("case")
        if case:
            label = f"贯穿案例：{case}"
            w = text_width(label) * 17 + 36
            pill = rr(s, 1240 - w, 652, w, 40, "FFFFFF", radius=20)
            tf = pill.text_frame
            tf.vertical_anchor = MSO_ANCHOR.MIDDLE
            tf.margin_left = tf.margin_right = 0
            p = tf.paragraphs[0]
            p.alignment = PP_ALIGN.CENTER
            add_rich(p, label, 12.5, DARK, True)

    # ---------- 学习目标 ----------
    def goals_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"], tag="本章目标")
        goals = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0]
        n = len(goals)
        cols = 2 if n > 3 else 1
        rows = math.ceil(n / cols)
        gw, gh = (1168 - (cols - 1) * 24) / cols, min(150, (540 - (rows - 1) * 22) / rows)
        top = 120 + (540 - rows * gh - (rows - 1) * 22) / 2
        for i, g in enumerate(goals):
            m = re.match(r"^\*\*([^*]+)\*\*\s*(.*)$", g)
            verb, rest = (m.group(1), m.group(2)) if m else ("", g)
            x, y = 56 + (i % cols) * (gw + 24), top + (i // cols) * (gh + 22)
            rr(s, x, y, gw, gh, GREY_BG, radius=14)
            badge(s, pick_icon(verb or rest), x + 16, y + gh / 2 - 26, 52, ACCENT, fallback=str(i + 1))
            if verb:
                vw = text_width(verb) * 26 + 28
                pill = rr(s, x + 84, y + gh / 2 - 18, vw, 36, SOFT, radius=10)
                txt(s, x + 84, y + gh / 2 - 18, vw, 36, verb, 20, DARK, True, align="c", anchor="m")
            else:
                vw = -12
            size = fit_px([rest], gw - vw - 120, gh - 16, 26, 15)
            txt(s, x + 80 + vw + 14, y + 8, gw - vw - 120, gh - 16, rest, size, INK, anchor="m")
        self.notes(s, sd["notes"])

    # ---------- 本章导航 ----------
    def map_slide(self, current=None, title="本章导航"):
        s = self.new()
        self.header(s, title, tag="")
        secs = self.sections
        n = len(secs)
        if not n:
            return s
        gap = 14
        w = (1168 - gap * (n - 1)) / n
        for i, (no, name) in enumerate(secs):
            x = 56 + i * (w + gap)
            lab = name.startswith(self.c.get("lab_section", "本章实验"))
            on = no == current
            fill = DARK if lab else (SOFT if on else GREY_BG)
            card = rr(s, x, 150, w, 300, fill, radius=14, line=ACCENT if on else None, width=3 if on else None)
            col_n = "FFFFFF" if lab else ACCENT
            col_t = "FFFFFF" if lab else INK
            ic = "flask" if lab else pick_icon(name, "book-2")
            d = min(64, w - 28)
            badge(s, ic, x + (w - d) / 2, 172, d, "FFFFFF" if lab else ACCENT, DARK if lab else "FFFFFF")
            txt(s, x + 10, 256, w - 20, 40, no or "实验", 28 if w > 120 else 22, col_n, True, align="c")
            if w < 200 and "：" in name and len(name) > 6:   # 窄格子只放冒号前的短名，避免一字一行
                name = name.split("：")[0]
            size = fit_px([name], w - 20, 130, 21, 14)
            txt(s, x + 10, 304, w - 20, 130, name, size, col_t, True, align="c")
            if i < n - 1:
                pass
        hint = self.cfg.get("case")
        if hint:
            txt(s, 56, 500, 1168, 60, f"本章用到的贯穿案例：**{hint}**", 20, MUTED, strong=DARK)
        return s

    # ---------- 节标题 ----------
    def section_slide(self, title):
        s = self.new()
        rect(s, 0, 0, W, P(684), SOFT)
        m = re.match(r"^(\d+(?:\.\d+)*) +(.*)$", title)
        no, name = (m.group(1), m.group(2)) if m else ("", title)
        if no:
            txt(s, 100, 210, 400, 150, no, 100, ACCENT, True, anchor="m")
            x = 100 + int(text_width(no) * eff(100) * 0.78) + 64
        else:
            x = 100
        ic = "flask" if name.startswith(self.c.get("lab_section", "本章实验")) else pick_icon(name)
        if ic and icon_png(ic, ACCENT):
            circle(s, 960, 150, 260, "FFFFFF")
            icon(s, ic, 1020, 210, 140, ACCENT)
        txt(s, x, 210, (900 if ic else 1180) - x, 150, name, 52 if text_width(name) < 12 else 40, "1F2933", True, anchor="m")
        # 进度条：本章各节
        n = len(self.sections)
        if n > 1:
            w = (1080 - 10 * (n - 1)) / n
            for i, (sno, sname) in enumerate(self.sections):
                on = (sno, sname) == (no, name) or (not no and sname == name)
                rr(s, 100 + i * (w + 10), 470, w, 10, ACCENT if on else "FFFFFF", radius=5)
                txt(s, 100 + i * (w + 10), 490, w, 26, sno or sname[:4], 14, ACCENT if on else MUTED, on)
        return s

    # ---------- 图、表、代码（沿用旧版） ----------
    def figure(self, s, kind, value, x, y, w, h):
        """放一张图：动画截图 + 二维码、Mermaid 图或普通图片"""
        if kind == "sim":
            url = f"{site_url(self.c)}sims/{value}/main.html"
            png, qr = sim_png(value), qr_png(url)
            cap = Inches(0.5)
            if png:
                picture(s, png, x, y, w - (Inches(1.3) if qr else 0), h - cap)
            else:
                self.missing.add("动画截图")
                placeholder(s, x, y, w - (Inches(1.3) if qr else 0), h - cap, f"交互动画：{value}\n（运行 npm run figures 生成截图）")
            if qr:
                s.shapes.add_picture(str(qr), x + w - Inches(1.2), y + h - cap - Inches(1.2), Inches(1.2), Inches(1.2))
            tf = box(s, x, y + h - cap, w, cap)
            add_rich(tf.paragraphs[0], "动手试一试：" + url, 11, MUTED)
        elif kind in ("mermaid", "mermaid-code"):
            code = self.mermaids[int(value) - 1] if kind == "mermaid" else value
            png = mermaid_png(code)
            if png:
                picture(s, png, x, y, w, h)
            else:
                self.missing.add("Mermaid 图")
                placeholder(s, x, y, w, h, "Mermaid 图（运行 npm run figures 生成图片）")
        elif kind == "image":
            alt, src = value
            p = self.image_path(src)
            if p:
                picture(s, p, x, y, w, h)
            else:
                placeholder(s, x, y, w, h, f"找不到图片 {src}")

    def table(self, s, rows, x, y, w, h):
        cells = [[plain_keep(c.strip()) for c in r.strip().strip("|").split("|")] for r in rows if not re.match(r"^\|[\s:|-]+\|$", r.strip())]
        nr, nc = len(cells), max(len(r) for r in cells)
        longest = max(text_width(c) for r in cells for c in r)
        size = 24 if nr <= 4 else 22 if nr <= 6 else 18 if nr <= 9 else 14
        if longest > 24:
            size -= 3
        if longest > 40:
            size = min(size, 13)
        row_h = min(int(h / nr), Pt(size * 2.6))
        shape = s.shapes.add_table(nr, nc, x, y, w, min(h, row_h * nr))
        tbl = shape.table
        widths = [max(text_width(r[j]) if j < len(r) else 0 for r in cells) + 2 for j in range(nc)]
        for j in range(nc):
            tbl.columns[j].width = int(w * widths[j] / sum(widths))
        for i, r in enumerate(cells):
            for j in range(nc):
                cell = tbl.cell(i, j)
                cell.text = ""
                cell.margin_left = cell.margin_right = Inches(0.1)
                cell.vertical_anchor = MSO_ANCHOR.MIDDLE
                cell.fill.solid()
                cell.fill.fore_color.rgb = rgb(ACCENT if i == 0 else ("FFFFFF" if i % 2 else GREY_BG))
                add_rich(cell.text_frame.paragraphs[0], r[j] if j < len(r) else "", size, "FFFFFF" if i == 0 else INK,
                         i == 0, strong="FFFFFF" if i == 0 else None)

    def code(self, s, code, x, y, w, h, numbers=False):
        lines = code.split("\n")
        longest = max(len(l) + (4 if numbers else 0) for l in lines) or 1
        size = max(10, min(22, int((h / 12700) / (len(lines) * 1.35 + 1.2)), int((w / 12700 - 30) / (longest * 0.62))))
        b = rect(s, x, y, w, min(h, Pt(size * 1.35 * len(lines) + size * 2)), "F5F7FA", LINE)
        tf = b.text_frame
        tf.word_wrap, tf.vertical_anchor = True, MSO_ANCHOR.TOP
        tf.margin_left = tf.margin_right = Inches(0.2)
        for k, l in enumerate(lines):
            p = tf.paragraphs[0] if k == 0 else tf.add_paragraph()
            p.alignment = PP_ALIGN.LEFT
            m = re.match(r"^(.*?)(\s+#\s*.*)?$", l)
            body, comment = m.group(1), m.group(2) or ""
            if numbers:
                r = p.add_run()
                r.text = f"{k + 1:>2}  "
                style_run(r, size, "B0BEC5", mono=True)
            r = p.add_run()
            r.text = body
            style_run(r, size, INK, mono=True)
            if comment:
                r = p.add_run()
                r.text = comment
                style_run(r, size, ACCENT, mono=True)
        return b

    # ---------- 默认内容页 ----------
    def content_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        items = sd["items"]
        text = [v for k, v in items if k == "bullet"] + [(0, v) for k, v in items if k in ("para", "quote")]
        figs = [(k, v) for k, v in items if k in ("sim", "mermaid", "mermaid-code", "image")]
        tables = [v for k, v in items if k == "table"]
        codes = [v for k, v in items if k == "code"]
        quizzes = [v for k, v in items if k == "quiz"]
        x, y, w, h = MARGIN, TOP - Inches(0.1), W - 2 * MARGIN, BOTTOM - TOP - Inches(0.05)
        tops = [v for k, v in items if k == "bullet" and v[0] == 0]
        if quizzes:
            self.quiz(s, quizzes[0])
        elif figs:
            if text:
                fw = int(w * 0.58)
                for i, (k, v) in enumerate(figs):
                    fh = h // len(figs)
                    self.figure(s, k, v, x, y + i * fh, fw, fh - Inches(0.1))
                self.icon_list(s, [t for lv, t in text if lv == 0], (x + fw) / 9525 + 24, y / 9525, (w - fw) / 9525 - 24, h / 9525)
            else:
                fw = w // len(figs)
                for i, (k, v) in enumerate(figs):
                    self.figure(s, k, v, x + i * fw, y, fw - Inches(0.15), h)
        elif tables or codes:
            if text:
                th = min(int(h * 0.35), Inches(0.55) * len(text) + Inches(0.2))
                textbox(s, x, y, w, th, text, size=min(20, fit_size(text, w, th, 20)))
                y, h = y + th + Inches(0.1), h - th - Inches(0.1)
            if tables:
                self.table(s, tables[0], x, y, w, h)
            else:
                self.code(s, codes[0], x, y, w, h)
        elif text and sd["type"] != "list" and 2 <= len(tops) <= 6 and all(lv <= 1 for lv, _ in text):
            self.icon_cards(sd["items"], s)
        elif text:
            textbox(s, x, y, w, h, text)
        self.notes(s, sd["notes"])
        return s

    # ---------- 图标卡片（纯要点页自动用） ----------
    def icon_cards(self, items, s, top=118, bottom=668):
        cards, cur, extra = [], None, []
        for k, v in items:
            if k == "bullet" and v[0] == 0:
                cur = [v[1], []]
                cards.append(cur)
            elif k == "bullet" and cur:
                cur[1].append(v[1])
            elif k in ("para", "quote"):
                extra.append(v)
        n = len(cards)
        if extra:
            band = min(110, 40 + 34 * len(extra))
            bottom -= band + 16
            rr(s, 56, bottom + 16, 1168, band, DARK, radius=16)
            icon(s, "bulb", 80, bottom + 16 + band / 2 - 20, 40, "FFFFFF")
            txt(s, 140, bottom + 26, 1060, band - 20, "\n".join(extra), fit_px(extra, 1060, band - 20, 24, 15), "FFFFFF",
                strong=SOFT, anchor="m")
        gap = 20
        if n <= 4:
            w = (1168 - gap * (n - 1)) / n
            h = bottom - top
            for i, (t, desc) in enumerate(cards):
                x = 56 + i * (w + gap)
                rr(s, x, top, w, h, SOFT if i % 2 == 0 else GREY_BG, radius=18)
                d = min(110, h * 0.32)
                badge(s, pick_icon(t, GENERIC[i % len(GENERIC)]), x + w / 2 - d / 2, top + 30, d, ACCENT)
                ty = top + 50 + d
                th = 100 if desc else h - d - 70
                tsize = fit_px([t], w - 40, th, 30, 16)
                txt(s, x + 20, ty, w - 40, th, t, tsize, "1F2933", True, align="c", anchor="t" if not desc else "m")
                if desc:
                    dh = h - d - 70 - th - 10
                    txt(s, x + 20, ty + th + 10, w - 40, dh, "\n".join(desc), fit_px(desc, w - 40, dh, 22, 13), "455A64", align="c")
        else:
            cols = 3 if n > 4 else 2
            rows = math.ceil(n / cols)
            w = (1168 - gap * (cols - 1)) / cols
            h = (bottom - top - gap * (rows - 1)) / rows
            for i, (t, desc) in enumerate(cards):
                x, y = 56 + (i % cols) * (w + gap), top + (i // cols) * (h + gap)
                rr(s, x, y, w, h, SOFT if (i + i // cols) % 2 == 0 else GREY_BG, radius=18)
                d = min(72, h - 40)
                badge(s, pick_icon(t, GENERIC[i % len(GENERIC)]), x + 22, y + 22, d, ACCENT)
                if desc:
                    txt(s, x + 30 + d, y + 22, w - 52 - d, d, t, fit_px([t], w - 52 - d, d, 28, 16), "1F2933", True, anchor="m")
                    txt(s, x + 22, y + 34 + d, w - 44, h - d - 50, "\n".join(desc), fit_px(desc, w - 44, h - d - 50, 24, 14), "455A64")
                else:
                    txt(s, x + 22, y + 34 + d, w - 44, h - d - 50, t, fit_px([t], w - 44, h - d - 50, 26, 14), INK, True)

    def icon_list(self, s, lines, x, y, w, h):
        """图旁边的要点：每条一行，前面一个小图标"""
        n = len(lines)
        gap = 14
        rh = min(130, (h - gap * (n - 1)) / max(n, 1))
        y0 = y + (h - n * rh - gap * (n - 1)) / 2
        for i, t in enumerate(lines):
            yy = y0 + i * (rh + gap)
            rr(s, x, yy, w, rh, GREY_BG, radius=14)
            badge(s, pick_icon(t, GENERIC[i % len(GENERIC)]), x + 14, yy + rh / 2 - 24, 48, ACCENT)
            txt(s, x + 76, yy + 6, w - 90, rh - 12, t, fit_px([t], w - 90, rh - 12, 24, 14), INK, anchor="m")

    # ---------- 场景插画页 ----------
    def scene_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        img = next((v for k, v in sd["items"] if k == "image"), None)
        path = self.image_path(img[1]) if img else None
        lines = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0] + [v for k, v in sd["items"] if k in ("para", "quote")]
        if path:
            rr(s, 56, 112, 640, 556, "F7EEE5", radius=18)
            picture(s, path, P(66), P(122), P(620), P(536), trim=False)
        else:
            self.missing.add("场景插画")
            placeholder(s, P(56), P(112), P(640), P(556), f"场景插画 {img[1] if img else ''}")
        self.icon_list(s, lines, 720, 112, 504, 556)
        self.notes(s, sd["notes"])

    # ---------- 矩阵图（如混淆矩阵） ----------
    def matrix_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        rows = next((v for k, v in sd["items"] if k == "table"), [])
        cells = [[c.strip() for c in r.strip().strip("|").split("|")] for r in rows if not re.match(r"^\|[\s:|-]+\|$", r.strip())]
        head, body = cells[0][1:], cells[1:]
        n = len(body)
        side = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0]
        gw = 700 if side else 1000
        x0, y0 = 56 + 170, 170
        cw, ch = (gw - 170) / len(head), (668 - y0 - 10) / n
        for j, hd in enumerate(head):
            txt(s, x0 + j * cw, 118, cw, 46, hd, 22, DARK, True, align="c", anchor="m")
        for i, r in enumerate(body):
            txt(s, 56, y0 + i * ch, 160, ch, r[0], 22, DARK, True, align="r", anchor="m")
            for j, c in enumerate(r[1:]):
                good = i == j
                rr(s, x0 + j * cw + 6, y0 + i * ch + 6, cw - 12, ch - 12, GOOD_BG if good else BAD_BG, radius=18)
                icon(s, "circle-check" if good else "circle-x", x0 + j * cw + 22, y0 + i * ch + 22, 36, GOOD if good else BAD)
                m = re.match(r"^\*\*([^*]+)\*\*\s*(.*)$", c)
                big, small = (m.group(1), m.group(2)) if m else (c, "")
                txt(s, x0 + j * cw + 10, y0 + i * ch + 30, cw - 20, ch * 0.45, big, 54, GOOD if good else BAD, True, align="c", anchor="m")
                if small:
                    txt(s, x0 + j * cw + 16, y0 + i * ch + ch * 0.55, cw - 32, ch * 0.35, small, 20, INK, align="c")
        if side:
            self.icon_list(s, side, 56 + gw + 30, 118, 1168 - gw - 30, 550)
        self.notes(s, sd["notes"])

    # ---------- 柱状图 ----------
    def chart_slide(self, sd):
        from pptx.chart.data import CategoryChartData
        from pptx.enum.chart import XL_CHART_TYPE, XL_LEGEND_POSITION, XL_LABEL_POSITION
        s = self.new()
        self.header(s, sd["title"])
        rows = next((v for k, v in sd["items"] if k == "table"), [])
        cells = [[strip_md(c.strip()) for c in r.strip().strip("|").split("|")] for r in rows if not re.match(r"^\|[\s:|-]+\|$", r.strip())]
        head, body = cells[0], cells[1:]
        num = lambda v: float(re.sub(r"[^\d.\-]", "", v) or 0)
        cd = CategoryChartData()
        cd.categories = [r[0] for r in body]
        for j in range(1, len(head)):
            cd.add_series(head[j], [num(r[j]) for r in body])
        side = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0]
        gw = 760 if side else 1168
        gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, P(56), P(116), P(gw), P(552), cd)
        ch = gf.chart
        ch.has_legend = len(head) > 2
        if ch.has_legend:
            ch.legend.position = XL_LEGEND_POSITION.TOP
            ch.legend.include_in_layout = False
            ch.legend.font.size = Pt(14)
        palette = [ACCENT, DARK, "90A4AE", "F59E0B"]
        for i, ser in enumerate(ch.series):
            ser.format.fill.solid()
            ser.format.fill.fore_color.rgb = rgb(palette[i % len(palette)])
            ser.data_labels.show_value = True
            ser.data_labels.font.size = Pt(14)
            ser.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
        ch.category_axis.tick_labels.font.size = Pt(16)
        ch.value_axis.tick_labels.font.size = Pt(12)
        ch.value_axis.has_major_gridlines = False
        ch.plots[0].gap_width = 60
        if side:
            self.icon_list(s, side, 56 + gw + 24, 116, 1168 - gw - 24, 552)
        self.notes(s, sd["notes"])

    # ---------- 时间线 ----------
    def timeline_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        ev = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0]
        n = len(ev)
        w = 1168 / n
        rr(s, 56, 386, 1168, 8, ACCENT, radius=4)
        for i, e in enumerate(ev):
            m = re.match(r"^\*\*([^*]+)\*\*\s*(.*)$", e)
            when, what = (m.group(1), m.group(2)) if m else ("", e)
            cx = 56 + w * i + w / 2
            badge(s, pick_icon(what, "flag"), cx - 34, 356, 68, ACCENT if "**" not in what else DARK)
            up = i % 2 == 0
            txt(s, cx - w / 2 + 6, 300 if up else 440, w - 12, 44, when, 28, ACCENT, True, align="c", anchor="b" if up else "t")
            txt(s, cx - w / 2 + 6, 150 if up else 490, w - 12, 140, what, fit_px([what], w - 12, 140, 24, 14), INK,
                align="c", anchor="b" if up else "t")
        self.notes(s, sd["notes"])


    # ---------- 课堂练习 ----------
    def quiz(self, s, n):
        q = self.quizzes[int(n) - 1]
        stem = q["stem"].replace("（　　）", "（    ）")
        tag = rr(s, 56, 120, 100, 34, SOFT, radius=10)
        txt(s, 56, 120, 100, 34, q["kind"] + "题", 18, DARK, True, align="c", anchor="m")
        opts = q["options"] or (["√ 正确", "× 错误"] if q["kind"] == "判断" else [])
        if q["kind"] == "判断" and [o.strip() for o in opts] == ["√", "×"]:
            opts = ["√ 正确", "× 错误"]
        code = q.get("code", "")
        if code:
            # 题干带代码：题干一行，代码在左，选项在右排成一列
            txt(s, 56, 170, 1168, 60, stem, fit_px([stem], 1168, 60, 30, 20), "1F2933", True)
            nl = code.count("\n") + 1
            ch = min(420, nl * 34 + 40)
            self.code(s, code, P(56), P(250), P(600), P(ch), numbers=True)
            cols, x0, wide, y0, area = 1, 690, 534, 250, 410
        else:
            size = fit_px([stem], 1168, 150, 32, 20)
            txt(s, 56, 170, 1168, 150, stem, size, "1F2933", True)
            cols = 2 if len(opts) > 2 or max(text_width(o) for o in opts) < 30 else 1
            x0, wide, y0, area = 56, 1168, 340, 320
        rows = math.ceil(len(opts) / cols)
        ow, oh = (wide - (cols - 1) * 24) / cols, min(96, (area - (rows - 1) * 16) / rows)
        for i, o in enumerate(opts):
            m = re.match(r"^([A-H√×])[.．、 ]\s*(.*)$", o)
            letter, body = (m.group(1), m.group(2)) if m else (chr(65 + i), o)
            x, y = x0 + (i % cols) * (ow + 24), y0 + (i // cols) * (oh + 16)
            rr(s, x, y, ow, oh, GREY_BG, radius=14)
            circle(s, x + 18, y + oh / 2 - 22, 44, ACCENT, letter, 20)
            txt(s, x + 80, y, ow - 96, oh, body, fit_px([body], ow - 96, oh - 10, 24, 15), INK, anchor="m")
        self.notes(s, f"答案：{q['answer']}\n{q['explain']}")

    # ---------- 情景 / 故事页 ----------
    def story_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        items = sd["items"]
        img = next((v for k, v in items if k == "image"), None)
        path = self.image_path(img[1]) if img else self.asset(self.cfg.get("character", ""))
        lines = [v[1] for k, v in items if k == "bullet"] + [v for k, v in items if k in ("para", "quote")]
        if path:
            picture(s, path, P(56), P(110), P(470), P(560), trim=False)
            x0 = 560
        else:
            x0 = 56
        w = 1224 - x0
        n = len(lines)
        gap = 16
        heights = []
        for l in lines:
            who, said = split_speaker(l)
            rows = max(1, math.ceil(text_width(said) / ((w - 60) / 33)))
            heights.append(rows * 48 + 36 + (26 if who else 0))
        total = sum(heights) + gap * (n - 1)
        scale = min(1, 540 / total) if total else 1
        y = 120 + max(0, (540 - total * scale) / 2)
        for l, hgt in zip(lines, heights):
            who, said = split_speaker(l)
            hgt *= scale
            me = not who
            rr(s, x0, y, w, hgt, SOFT if me else "FFFFFF", radius=20, line=None if me else ACCENT, width=2)
            yy = y + 12
            if who:
                txt(s, x0 + 24, yy, w - 48, 22, who, 15 * scale ** .5, ACCENT, True)
                yy += 26 * scale
            txt(s, x0 + 24, yy, w - 48, hgt - (yy - y) - 8, said, 26 * scale ** .5, INK, anchor="m")
            y += hgt + gap * scale
        self.notes(s, sd["notes"])

    # ---------- 大问题页 ----------
    def question_slide(self, sd):
        s = self.new(dark=True)
        rect(s, 0, 0, W, H, DARK)
        lines = [v[1] for k, v in sd["items"] if k == "bullet"] + [v for k, v in sd["items"] if k in ("para", "quote")]
        q, hints = (lines[0], lines[1:]) if lines else (sd["title"], [])
        txt(s, 90, 110, 1100, 34, (self.cur_section + "  " if self.cur_section else "") + sd["title"], 22, "C9D1E6")
        circle(s, 1010, 70, 220, "FFFFFF")
        icon(s, "question-mark", 1055, 115, 130, DARK)
        size = fit_px([q], 860, 300, 58, 30)
        txt(s, 90, 170, 860, 320, q, size, "FFFFFF", True, strong=SOFT, spacing=1.3, anchor="m")
        if hints:
            rect(s, P(90), P(520), P(5), P(36 * len(hints)), "FFFFFF")
            txt(s, 112, 518, 1060, 40 * len(hints), "\n".join(hints), 22, "E3E8F4", strong="FFFFFF")
        self.notes(s, sd["notes"])

    # ---------- 大数字页 ----------
    def number_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        bullets = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0]
        rest = [v for k, v in sd["items"] if k in ("para", "quote")]
        n = len(bullets)
        gap = 24
        w = (1168 - gap * (n - 1)) / max(n, 1)
        for i, b in enumerate(bullets):
            m = re.match(r"^\*\*([^*]+)\*\*\s*(.*)$", b)
            v, u = (m.group(1), m.group(2)) if m else ("", b)
            x = 56 + i * (w + gap)
            rr(s, x, 150, w, 300, GREY_BG if i else SOFT, radius=18)
            ic = pick_icon(u)
            u = ICON_RE.sub("", u, count=1).strip()
            if ic:
                badge(s, ic, x + 24, 170, 48, ACCENT)
            vs = min(84, (w - 48) / (len(v) * 0.72 * FS))
            txt(s, x + 24, 220, w - 48, 100, v, vs, ACCENT, True, anchor="m")
            txt(s, x + 24, 330, w - 48, 110, u, fit_px([u], w - 48, 100, 24, 15), "455A64")
        if rest:
            txt(s, 56, 490, 1168, 160, "\n".join(rest), 22, INK)
        self.notes(s, sd["notes"])

    # ---------- 对比卡 / 易错对照 ----------
    def columns(self, items):
        cols, cur = [], None
        for k, v in items:
            if k == "h3":
                cur = {"title": v, "lines": []}
                cols.append(cur)
            elif k in ("bullet", "para", "quote") and cur is not None:
                cur["lines"].append(v if k == "bullet" else (0, v))
        return cols

    def compare_slide(self, sd, mistake=False):
        s = self.new()
        self.header(s, sd["title"])
        cols = self.columns(sd["items"])
        n = max(1, len(cols))
        gap = 28
        w = (1168 - gap * (n - 1)) / n
        size = min([fit_size(c["lines"], P(w - 56), P(440), 22, 18) for c in cols if c["lines"]] or [24])
        need = max([text_need(c["lines"], P(w - 56), size) for c in cols] or [0]) / 0.75   # 像素
        ch = min(555, max(260, need * 1.15 + 120))
        top = 115 + (555 - ch) / 3
        for i, col in enumerate(cols):
            t = col["title"]
            bad = mistake and i == 0 or t.startswith(("✗", "×", "错"))
            good = mistake and i == n - 1 or t.startswith(("✓", "√", "对", "正确"))
            fill, head = (BAD_BG, BAD) if bad else (GOOD_BG, GOOD) if good else ((SOFT, DARK) if i % 2 == 0 else (GREY_BG, INK))
            x = 56 + i * (w + gap)
            rr(s, x, top, w, ch, fill, radius=18)
            ic = "circle-x" if bad else "circle-check" if good else pick_icon(t)
            if ic and icon_png(ic, head):
                icon(s, ic, x + 26, top + 22, 40, head)
                txt(s, x + 76, top + 22, w - 100, 44, re.sub(r"^[✗✓×√]\s*", "", t), 28, head, True, strong=head, anchor="m")
            else:
                txt(s, x + 28, top + 22, w - 56, 44, t, 28, head, True, strong=head)
            if col["lines"]:
                tf = textbox(s, P(x + 24), P(top + 88), P(w - 48), P(ch - 100), col["lines"], size=size)
                if bad or good:
                    for p in tf.paragraphs:
                        if p.runs and p.runs[0].text.strip() == "■":
                            p.runs[0].text = "✗ " if bad else "✓ "
                            p.runs[0].font.size = Pt(size)
                            p.runs[0].font.color.rgb = rgb(head)
        rest = [v for k, v in sd["items"] if k == "para" and not any(v == l[1] for c in cols for l in c["lines"])]
        self.notes(s, sd["notes"])

    # ---------- 步骤流 ----------
    def steps_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        steps, cur = [], None
        for k, v in sd["items"]:
            if k == "bullet" and v[0] == 0:
                cur = [v[1], []]
                steps.append(cur)
            elif k == "bullet" and cur:
                cur[1].append(v[1])
        rest = [v for k, v in sd["items"] if k in ("para", "quote")]
        n = len(steps)
        gap = 34
        w = (1168 - gap * (n - 1)) / max(n, 1)
        top, hgt = 150, 380 if rest else 470
        for i, (title, desc) in enumerate(steps):
            x = 56 + i * (w + gap)
            rr(s, x, top, w, hgt, SOFT if i % 2 == 0 else GREY_BG, radius=18)
            d = min(84, w - 40)
            badge(s, pick_icon(title), x + w / 2 - d / 2, top + 24, d, ACCENT, fallback=str(i + 1))
            txt(s, x + 16, top + 30 + d, w - 32, 24, f"第 {i + 1} 步", 15, MUTED, align="c")
            tsize = fit_px([title], w - 32, 70, 24, 15)
            txt(s, x + 16, top + 58 + d, w - 32, 70, title, tsize, "1F2933", True, align="c")
            if desc:
                dsize = fit_px(desc, w - 36, hgt - 230, 22, 13)
                txt(s, x + 18, top + 214, w - 36, hgt - 230, "\n".join(desc), dsize, "455A64", align="c")
            if i < n - 1:
                arrow = rr(s, x + w + 6, top + hgt / 2 - 12, gap - 12, 24, ACCENT, shape=MSO_SHAPE.RIGHT_ARROW)
        if rest:
            txt(s, 56, top + hgt + 24, 1168, 120, "\n".join(rest), 21, INK)
        self.notes(s, sd["notes"])

    # ---------- 概念卡 ----------
    def concept_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        items = sd["items"]
        term = next((v for k, v in items if k == "h3"), sd["title"])
        defs = [v for k, v in items if k == "para"]
        bullets = [v for k, v in items if k == "bullet"]
        quotes = [v for k, v in items if k == "quote"]
        rr(s, 56, 112, 1168, 180, DARK, radius=18)
        m = re.match(r"^(.*?)\s*[（(]([A-Za-z][^）)]*)[）)]\s*$", term)
        name, en = (m.group(1), m.group(2)) if m else (term, "")
        ic = pick_icon(term)
        if ic:
            icon(s, ic, 1110, 130, 84, SOFT)
        txt(s, 90, 124, 1000, 56, name, 38, "FFFFFF", True)
        if en:
            txt(s, 90, 186, 1100, 24, en, 16, "C9D1E6")
        if defs:
            txt(s, 90, 220, 1000, 66, "\n".join(defs), fit_px(defs, 1000, 66, 22, 15), "FFFFFF", strong=SOFT, anchor="m")
        bw = 700 if quotes else 1168
        if bullets:
            textbox(s, P(64), P(320), P(bw - 20), P(350), bullets, size=fit_size(bullets, P(bw - 20), P(340), 24, 18))
        if quotes:
            quotes = [re.sub(r"^打个比方[：:]\s*", "", q) for q in quotes]   # 标签已写“打个比方”，正文不重复
            x = 56 + bw + 24
            rr(s, x, 320, 1224 - x, 350, SOFT, radius=18)
            icon(s, "bulb", x + 24, 336, 30, ACCENT)
            txt(s, x + 60, 338, 1224 - x - 86, 30, "打个比方", 18, ACCENT, True)
            txt(s, x + 26, 378, 1224 - x - 52, 280, "\n".join(quotes), fit_px(quotes, 1224 - x - 52, 270, 23, 14), INK)
        self.notes(s, sd["notes"])

    # ---------- 课堂活动 ----------
    def activity_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"], tag="课堂活动")
        items = sd["items"]
        minutes, lines, qr_url = "", [], ""
        for k, v in items:
            t = v[1] if k == "bullet" else v
            q = re.match(r"^(?:二维码|扫码)[：:] *(\S+)$", t) if k in ("para", "bullet") else None
            if q:   # “自己动手”页：扫码直达教材动画、在线实验或指定题目；相对路径接在网站地址后面
                qr_url = q.group(1) if q.group(1).startswith("http") else site_url(self.c) + q.group(1).lstrip("/")
            elif k in ("para", "bullet") and re.match(r"^(时间|用时|⏱)[：: ]*", t):
                minutes = re.sub(r"^(时间|用时|⏱)[：: ]*", "", t)
            elif k in ("bullet", "para"):
                lines.append(t)
        rr(s, 56, 120, 230, 540, ACCENT, radius=18)
        num = re.match(r"(\d+)\s*(.*)", minutes)
        txt(s, 56, 250, 230, 110, num.group(1) if num else "⏱", 84, "FFFFFF", True, align="c", anchor="m")
        txt(s, 56, 360, 230, 40, (num.group(2) or "分钟") if num else minutes, 24, "FFFFFF", align="c")
        qr = qr_png(qr_url) if qr_url else None
        if qr:
            txt(s, 56, 140, 230, 40, "自己动手", 24, "FFFFFF", True, align="c")
            s.shapes.add_picture(str(qr), P(101), P(430), P(140), P(140))
            txt(s, 56, 580, 230, 40, "扫码打开", 18, SOFT, align="c")
        else:
            icon(s, "users-group", 131, 150, 80, "FFFFFF")
            txt(s, 56, 560, 230, 60, "计时开始", 18, SOFT, align="c")
        n = len(lines)
        gap = 16
        h = min(110, (540 - gap * (n - 1)) / max(n, 1))
        for i, l in enumerate(lines):
            y = 120 + i * (h + gap)
            rr(s, 316, y, 908, h, GREY_BG, radius=14)
            circle(s, 336, y + h / 2 - 22, 44, ACCENT, str(i + 1), 20)
            txt(s, 400, y, 800, h, l, fit_px([l], 800, h - 12, 24, 15), INK, anchor="m")
        self.notes(s, sd["notes"])

    # ---------- 实验任务卡 ----------
    def lab_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"], tag=self.c.get("lab_section", "本章实验"))
        rows = next((v for k, v in sd["items"] if k == "table"), [])
        cells = [[c.strip() for c in r.strip().strip("|").split("|")] for r in rows if not re.match(r"^\|[\s:|-]+\|$", r.strip())]
        head, data = (cells[0], cells[1:]) if cells else ([], [])
        idx = {name: j for j, name in enumerate(head)}
        n = len(data)
        gap = 24
        w = (1168 - gap * (n - 1)) / max(n, 1)
        for i, r in enumerate(data):
            get = lambda key: next((r[j] for name, j in idx.items() if key in name and j < len(r)), "")
            name, kind, dur, what = r[0], get("类型"), get("时长"), get("内容")
            ext = "☆" in kind or "拓展" in kind
            x = 56 + i * (w + gap)
            rr(s, x, 120, w, 470, GREY_BG if ext else SOFT, radius=18)
            rr(s, x, 120, w, 92, DARK if not ext else "607D8B", radius=18)
            rect(s, P(x), P(180), P(w), P(32), DARK if not ext else "607D8B")
            no = name if name.startswith(self.c.get("lab_word", "实验")) else f"{self.c.get('lab_word', '实验')} {name}"
            icon(s, "flask" if not ext else "rocket", x + w - 70, 134, 46, "FFFFFF")
            txt(s, x + 24, 136, w - 96, 40, no, 28, "FFFFFF", True)
            txt(s, x + 24, 176, w - 48, 30, kind.replace("★", "★ ").replace("☆", "☆ ").strip(), 17, "E3E8F4")
            txt(s, x + 24, 236, w - 48, 220, what, fit_px([what], w - 48, 200, 28, 16), "1F2933", True)
            if dur:
                txt(s, x + 24, 530, w - 48, 40, f"⏱ {dur}", 20, ACCENT, True)
        rest = [v[1] for k, v in sd["items"] if k == "bullet"] + [v for k, v in sd["items"] if k == "para"]
        if rest:
            txt(s, 56, 606, 1168, 60, "　".join(rest), 18, MUTED)
        self.notes(s, sd["notes"])

    def card_row(self, s, notes, y, h, numbered=True):
        """一排说明卡（最多 4 张一行）"""
        n = len(notes)
        cols = min(n, 4)
        rows = math.ceil(n / cols)
        gap = 16
        w = (1168 - gap * (cols - 1)) / cols
        ch = (h - gap * (rows - 1)) / rows
        for i, l in enumerate(notes):
            x, yy = 56 + (i % cols) * (w + gap), y + (i // cols) * (ch + gap)
            rr(s, x, yy, w, ch, SOFT, radius=14)
            if numbered:
                circle(s, x + 16, yy + 18, 36, ACCENT, str(i + 1), 17)
            ty = yy + (60 if numbered and ch > 120 else 10)
            tx = x + (64 if numbered and ch <= 120 else 20)
            tw_, th_ = x + w - tx - 14, yy + ch - ty - 10
            txt(s, tx, ty, tw_, th_, l, fit_px([l], tw_, th_, 24, 13), INK, anchor="m")

    # ---------- 代码讲解 ----------
    def codex_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        code = next((v for k, v in sd["items"] if k == "code"), "")
        notes = [v[1] for k, v in sd["items"] if k == "bullet"]
        lines = code.split("\n")
        if notes and (len(lines) <= 3 or max(map(len, lines)) > 40):     # 代码短或行很长：代码在上，说明卡在下
            ch = min(300, len(lines) * 40 + 60)
            b = self.code(s, code, P(56), P(120), P(1168), P(ch), numbers=len(lines) > 1)
            top = 120 + b.height / 9525 + 30
            self.card_row(s, notes, top, min(300, 668 - top))
            self.notes(s, sd["notes"])
            return
        cw = 720 if notes else 1168
        self.code(s, code, P(56), P(116), P(cw), P(550), numbers=True)
        n = len(notes)
        gap = 14
        h = min(120, (550 - gap * (n - 1)) / max(n, 1))
        for i, l in enumerate(notes):
            y = 116 + i * (h + gap)
            x = 56 + cw + 24
            rr(s, x, y, 1224 - x, h, SOFT, radius=14)
            m = re.match(r"^([①-⑳])\s*(.*)$", l)
            mark, body = (m.group(1), m.group(2)) if m else (str(i + 1), l)
            circle(s, x + 14, y + h / 2 - 18, 36, ACCENT, mark if not m else str("①②③④⑤⑥⑦⑧⑨⑩".index(mark) + 1), 17)
            txt(s, x + 62, y, 1224 - x - 76, h, body, fit_px([body], 1224 - x - 76, h - 10, 21, 13), INK, anchor="m")
        self.notes(s, sd["notes"])

    # ---------- 终端页（Linux 等系统类课程） ----------
    def terminal_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        code = next((v for k, v in sd["items"] if k == "code"), "")
        side = [v[1] for k, v in sd["items"] if k == "bullet"]
        lines = code.split("\n")
        longest = max(len(prompt_of(self.cfg)) + 1 + len(l) if l.startswith("$") else len(l) for l in lines)
        stack = side and longest > 46          # 行很长：终端占满宽度，说明卡放下面
        tw = 1168 if (stack or not side) else 760
        size_px = max(12, min(28, (tw - 52) / (longest * 0.61), (480 if not stack else 330) / (len(lines) * 1.6 + 0.5)))
        th = 556 if not stack else min(556 - 140, len(lines) * size_px * 1.5 + 70)
        rr(s, 56, 112, tw, th, "0F172A", radius=16)
        for i, c in enumerate(("F87171", "FBBF24", "4ADE80")):
            circle(s, 80 + i * 22, 130, 13, c)
        prompt = self.cfg.get("prompt", "$")
        size = size_px * 0.75
        tf = box(s, P(80), P(152), P(tw - 48), P(th - 50))
        tf.margin_left = tf.margin_right = 0
        for k, l in enumerate(lines):
            p = tf.paragraphs[0] if k == 0 else tf.add_paragraph()
            p.line_spacing = 1.2
            pm = re.match(r"^(\$|>>>|\.\.\.|>)(?: |$)", l)
            if pm:
                # $ 用课程设定的提示符；>>>、...、>（命令行）原样显示
                shown = prompt if pm.group(1) == "$" else pm.group(1)
                m = re.match(r"^(?:\$|>>>|\.\.\.|>) ?(.*?)(\s+#\s*.*)?$", l)
                r = p.add_run(); r.text = shown + " "; style_run(r, size, "4ADE80", True, mono=True)
                r = p.add_run(); r.text = m.group(1); style_run(r, size, "FFFFFF", True, mono=True)
                if m.group(2):
                    r = p.add_run(); r.text = m.group(2); style_run(r, size, "FBBF24", mono=True)
            elif l.startswith("# "):
                r = p.add_run(); r.text = l; style_run(r, size, "FBBF24", mono=True)
            else:
                r = p.add_run(); r.text = l or " "; style_run(r, size, "94A3B8", mono=True)
        if side and stack:
            self.card_row(s, side, 112 + th + 20, 668 - (112 + th + 20), numbered=False)
        elif side:
            n = len(side)
            gap = 14
            x = 56 + tw + 24
            h = min(130, (556 - gap * (n - 1)) / n)
            for i, l in enumerate(side):
                y = 112 + i * (h + gap)
                rr(s, x, y, 1224 - x, h, SOFT, radius=14)
                rect(s, P(x), P(y + 14), P(6), P(h - 28), ACCENT)
                txt(s, x + 22, y, 1224 - x - 36, h, l, fit_px([l], 1224 - x - 36, h - 10, 21, 13), INK, anchor="m")
        self.notes(s, sd["notes"])

    # ---------- 文本高亮标注（NLP 等语言类课程） ----------
    def highlight_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        texts = [v for k, v in sd["items"] if k == "para"]
        bullets = [v for k, v in sd["items"] if k == "bullet"]
        labels = []
        for t in texts:
            for _, lab in re.findall(r"\[([^\]]+)\]\{([^}]+)\}", t):
                if lab not in labels:
                    labels.append(lab)
        color = {lab: HL_COLORS[i % len(HL_COLORS)] for i, lab in enumerate(labels)}
        y = 125
        for t in texts:
            parts = re.split(r"(\[[^\]]+\]\{[^}]+\})", t)
            plain_len = sum(text_width(re.sub(r"\[([^\]]+)\]\{[^}]+\}", r"\1", t)) for _ in [0])
            size = 34 if plain_len < 26 else 28 if plain_len < 40 else 24
            rows = math.ceil(plain_len / (1168 / size))
            hgt = rows * size * 1.9 + 24
            rr(s, 56, y, 1168, hgt, GREY_BG, radius=16)
            tf = box(s, P(84), P(y + 12), P(1112), P(hgt - 24))
            tf.vertical_anchor = MSO_ANCHOR.MIDDLE
            p = tf.paragraphs[0]
            p.line_spacing = 1.5
            for part in parts:
                m = re.match(r"^\[([^\]]+)\]\{([^}]+)\}$", part)
                if m:
                    r = p.add_run(); r.text = m.group(1)
                    style_run(r, size * 0.75, INK, True)
                    highlight_run(r, color[m.group(2)])
                    r = p.add_run(); r.text = f"{m.group(2)}"
                    style_run(r, size * 0.38, MUTED)
                elif part:
                    r = p.add_run(); r.text = part
                    style_run(r, size * 0.75, INK)
            y += hgt + 16
        # 图例
        x = 56
        for lab in labels:
            rr(s, x, y + 6, 26, 18, color[lab], radius=4)
            txt(s, x + 34, y, 200, 30, lab, 18, "455A64", anchor="m")
            x += 34 + text_width(lab) * 18 + 30
        if bullets:
            y += 50
            textbox(s, P(56), P(y), P(1168), P(668 - y), bullets, size=fit_size(bullets, P(1168), P(660 - y), 22, 18))
        self.notes(s, sd["notes"])

    # ---------- 下一章预告 ----------
    def next_slide(self, sd):
        s = self.new(dark=True)
        rect(s, 0, 0, W, H, DARK)
        rect(s, 0, 0, P(14), H, ACCENT)
        lines = [v[1] for k, v in sd["items"] if k == "bullet"]
        last = lines[-1] if lines and (re.match(r"^第 *\d+ *章", lines[-1]) or sd["title"] != "下一章预告") else ""
        body = [l for l in lines if l != last]
        icon(s, "player-track-next", 1040, 420, 180, ACCENT)
        txt(s, 90, 90, 1100, 40, sd["title"], 26, "C9D1E6")
        if last:
            txt(s, 90, 140, 1100, 90, last.replace("**", ""), 46, "FFFFFF", True)
        y = 290
        for l in body:
            rect(s, P(90), P(y + 12), P(10), P(10), ACCENT)
            txt(s, 118, y, 1060, 40, l, 26, "FFFFFF", strong=SOFT)
            y += 64
        self.notes(s, sd["notes"])

    # ---------- 上节回顾 ----------
    def recall_slide(self, sd):
        """开场 2–3 道快问快答，不看书作答；答案写在备注"""
        s = self.new()
        self.header(s, sd["title"] or "上节回顾", tag="开场")
        qs = [v[1] for k, v in sd["items"] if k == "bullet" and v[0] == 0][:4]
        rr(s, 56, 120, 230, 540, ACCENT, radius=18)
        icon(s, "history", 131, 200, 80, "FFFFFF")
        txt(s, 56, 320, 230, 50, "不看书", 30, "FFFFFF", True, align="c")
        txt(s, 56, 372, 230, 40, "先想，再说", 22, "FFFFFF", align="c")
        txt(s, 56, 560, 230, 60, "每题约 30 秒", 18, SOFT, align="c")
        n, gap = len(qs), 16
        h = min(130, (540 - gap * (n - 1)) / max(n, 1))
        for i, q in enumerate(qs):
            y = 120 + i * (h + gap)
            rr(s, 316, y, 908, h, GREY_BG, radius=14)
            circle(s, 336, y + h / 2 - 22, 44, ACCENT, str(i + 1), 20)
            txt(s, 400, y, 800, h, q, fit_px([q], 800, h - 12, 26, 15), INK, anchor="m")
        self.notes(s, sd["notes"])

    # ---------- 出门条 ----------
    def exit_slide(self, sd=None):
        """下课前 1–2 分钟：每人写两句话，下次课开头回应"""
        s = self.new()
        self.header(s, "出门条", tag="下课前")
        lines = [v[1] for k, v in sd["items"] if k == "bullet"] if sd else []
        lines = lines or ["今天最重要的一点是……", "我还不太懂的是……"]
        icons = ["bulb", "help-circle", "writing"]
        n = len(lines)
        w = (1168 - 24 * (n - 1)) / n
        for i, l in enumerate(lines):
            x = 56 + i * (w + 24)
            rr(s, x, 150, w, 330, GREY_BG, radius=18)
            icon(s, icons[i % 3], x + w / 2 - 40, 190, 80, ACCENT)
            txt(s, x + 30, 300, w - 60, 150, l, fit_px([l], w - 60, 140, 30, 18), "1F2933", True, align="c", anchor="m")
        rr(s, 56, 510, 1168, 110, SOFT, radius=18)
        icon(s, "message-circle", 90, 535, 60, ACCENT)
        txt(s, 170, 510, 1020, 110, "用 1 分钟写下来，发在直播聊天区或记在笔记本上；下次课开头老师挑几条回应。", 22, INK, anchor="m")
        self.notes(s, (sd["notes"] if sd else "") or "【建议 2 分钟】请每位同学写两句话发在聊天区。课后浏览一遍，下次课开头用 2 分钟回应最集中的疑问。")

    def goal_tag(self, goals):
        """活动、练习页右上角标出对应的学习目标"""
        s = self.prs.slides[-1]
        t = "对应目标 " + " · ".join(str(g) for g in sorted(set(goals)))
        w = 20 + text_width(t) * 14
        pill = rr(s, 1224 - w, 48, w, 28, SOFT, radius=14)
        tf = pill.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER
        add_rich(p, t, 11.5, ACCENT, True)

    # ---------- 组装 ----------
    LAYOUTS = {"story": "story_slide", "question": "question_slide", "number": "number_slide",
               "compare": "compare_slide", "steps": "steps_slide", "concept": "concept_slide",
               "activity": "activity_slide", "lab": "lab_slide", "codex": "codex_slide",
               "terminal": "terminal_slide", "highlight": "highlight_slide", "next": "next_slide",
               "scene": "scene_slide", "matrix": "matrix_slide", "chart": "chart_slide", "timeline": "timeline_slide",
               "cards": "cards_slide", "recall": "recall_slide", "exit": "exit_slide"}

    # ---------- 课程思政 · 思维工具微课 ----------
    def ideology_slide(self, e, notes=""):
        """左边视频封面（点击播放），右边标题、思维工具、简介、讨论题和二维码"""
        s = self.new()
        self.header(s, "课程思政 · 思维工具微课", tag="课程思政")
        url = site_url(self.c) + e["video"]
        cover = self.asset(e.get("cover"))
        x, y, w, h = 56, 118, 680, 383
        rr(s, x - 6, y - 6, w + 12, h + 12, DARK, radius=16)
        if cover:
            pic = picture(s, cover, P(x), P(y), P(w), P(h), trim=False, cover=True)
            pic.click_action.hyperlink.address = url
        else:
            self.missing.add("微课封面")
            placeholder(s, P(x), P(y), P(w), P(h), f"微课封面 {e.get('cover', '')}")
        play = rr(s, x + 20, y + h - 100, 80, 80, ACCENT, shape=MSO_SHAPE.OVAL)
        play.click_action.hyperlink.address = url
        icon(s, "player-play", x + 42, y + h - 78, 36, "FFFFFF")
        pill = rr(s, x + w - 104, y + h - 46, 92, 34, "1F2933", radius=17)
        txt(s, x + w - 104, y + h - 46, 92, 34, e.get("duration", ""), 18, "FFFFFF", True, align="c", anchor="m")
        st = e.get('section_title', '')
        where = f"网页教材第 {e['chapter']} 章 · {e['section']} {st if len(st) <= 10 else ''} 末尾".replace("  ", " ")
        txt(s, x, 520, w, 28, f"微课 {e['id']} · {where}", 16, MUTED)
        txt(s, x, 550, w, 24, "点击封面播放（需联网）；视频片头片尾标有 AI 生成", 14, MUTED)
        # 右侧
        rx, rw = 772, 452
        tool = e.get("tool", "")
        tw = min(rw, 80 + text_width("思维工具：" + tool) * 24)
        rr(s, rx, 118, tw, 44, SOFT, radius=22)
        icon(s, "bulb", rx + 14, 128, 24, ACCENT)
        txt(s, rx + 46, 118, tw - 50, 44, f"思维工具：**{tool}**", 19, DARK, anchor="m", strong=ACCENT)
        title = e.get("title", "")
        txt(s, rx, 180, rw, 110, title, fit_px([title], rw, 110, 34, 24), "1F2933", True)
        summ = e.get("summary", "")
        txt(s, rx, 300, rw, 100, summ, fit_px([summ], rw, 100, 20, 15), "455A64")
        ask = e.get("ask") or f"看完说说：“{tool}”这个思维工具，在你的学习或工作里能用在哪儿？"
        rr(s, rx, 412, rw, 120, GREY_BG, radius=14)
        icon(s, "messages", rx + 16, 428, 26, ACCENT)
        txt(s, rx + 52, 426, rw - 68, 98, ask, fit_px([ask], rw - 68, 98, 20, 15), INK)
        qr = qr_png(url)
        if qr:
            s.shapes.add_picture(str(qr), P(rx), P(548), P(120), P(120))
            txt(s, rx + 136, 560, rw - 136, 30, "扫码在手机上观看", 18, DARK, True)
            txt(s, rx + 136, 594, rw - 136, 60, url.replace("https://", ""), 13, MUTED)
        base = (f"【建议 {math.ceil(video_minutes(e.get('duration')) + 2)} 分钟】课程思政 · 思维工具微课 {e['id']}"
                f"（{e.get('duration', '')}）：点击封面或扫码播放，看完用右侧问题讨论 2 分钟。\n视频地址：{url}")
        self.notes(s, base + ("\n" + notes if notes.strip() else ""))
        self.ideology_done.add(e["id"])
        return s

    def ideology_for_section(self, sec):
        """离开小节 sec 时，补上锚在这一节末尾、底稿里又没有手动放的微课"""
        for e in self.ideology:
            if e["id"] not in self.ideology_done and e["id"] not in self.ideology_manual and (str(e["section"]) == sec or str(e["section"]).startswith(sec + ".")):
                self.ideology_slide(e)
                self.total += video_minutes(e.get("duration")) + 2

    def cards_slide(self, sd):
        s = self.new()
        self.header(s, sd["title"])
        self.icon_cards(sd["items"], s)
        self.notes(s, sd["notes"])

    # ---------- 讲课时长 ----------
    MINUTES = {"story": 3, "question": 2, "number": 2, "compare": 2, "mistake": 2.5, "steps": 2.5, "concept": 2.5,
               "lab": 2, "codex": 3, "terminal": 2.5, "highlight": 2.5, "scene": 2, "matrix": 3, "chart": 2,
               "timeline": 2, "cards": 2}

    def minutes(self, sd):
        m = re.search(r"【建议\s*([\d.]+)\s*分钟】", sd.get("notes", ""))
        if m:
            return float(m.group(1))
        kinds = {k for k, _ in sd.get("items", [])}
        if sd.get("kind") == "section":
            return 0.3
        if sd["type"] == "activity":
            t = re.search(r"时间[：: ]*(\d+)", "\n".join(v[1] if k == "bullet" else str(v) for k, v in sd["items"]))
            return float(t.group(1)) if t else 5
        if "ideology" in kinds:
            e = next((e for e in self.ideology if e["id"] == dict(sd["items"]).get("ideology")), {})
            return math.ceil(video_minutes(e.get("duration")) + 2)
        if "quiz" in kinds:
            return 1.5
        if "sim" in kinds:
            return 4
        if sd["title"] == "学习目标":
            return 1
        if sd["title"] in ("下一章预告", "课程展望"):
            return 1
        return self.MINUTES.get(sd["type"], 2 if kinds & {"table", "mermaid", "code", "image"} else 1.5)

    def stamp(self, sd):
        """在这页备注最前面写上建议用时，并累计"""
        mins = self.minutes(sd)
        self.total += mins
        slide = self.prs.slides[-1]
        tf = slide.notes_slide.notes_text_frame
        old = tf.text
        if "【建议" not in old:
            tf.text = f"【建议 {mins:g} 分钟】" + ("\n" + old if old else "")
        return mins

    def build(self, slides):
        for sd in slides:
            if sd["kind"] == "section":
                m = re.match(r"^(\d+(?:\.\d+)*) +(.*)$", sd["title"])
                self.sections.append((m.group(1), m.group(2)) if m else ("", sd["title"]))
        self.total = 0
        self.ideology_manual = {v for sd in slides for k, v in sd["items"] if k == "ideology"}
        self.title_slide()
        mapped = False
        has_exit = any(sd["type"] == "exit" for sd in slides)
        goals_n = next((sum(1 for k, v in sd["items"] if k == "bullet" and v[0] == 0)
                        for sd in slides if sd["title"] == "学习目标"), 0)
        covered = set()
        for sd in slides:
            t = sd["type"]
            if sd["kind"] == "section" and self.cur_section:
                self.ideology_for_section(self.cur_section)
            if any(k == "ideology" for k, _ in sd["items"]):
                e = next((e for e in self.ideology if e["id"] == dict(sd["items"]).get("ideology")), None)
                if e:
                    self.ideology_slide(e, sd["notes"])
                    self.stamp(sd)
                else:
                    print(f"  ! slides/ideology.yml 里没有本章的微课 {dict(sd['items']).get('ideology')}，这页跳过")
                continue
            if sd["kind"] == "section":
                m = re.match(r"^(\d+(?:\.\d+)*) +", sd["title"])
                self.cur_section = m.group(1) if m else ""
                if not mapped and self.cfg.get("map", True) and self.sections:
                    self.map_slide()
                    self.total += 1
                    mapped = True
                s = self.section_slide(sd["title"])
                self.notes(s, sd["notes"])
                self.stamp(sd)
                continue
            elif t == "mistake":
                self.compare_slide(sd, mistake=True)
            elif t in self.LAYOUTS:
                getattr(self, self.LAYOUTS[t])(sd)
            elif t == "map":
                self.notes(self.map_slide(title=sd["title"]), sd["notes"])
                mapped = True
            elif sd["title"] == "学习目标":
                self.goals_slide(sd)
            elif sd["title"] in ("下一章预告", "课程展望"):
                if not has_exit:
                    self.exit_slide()
                    self.total += 2
                self.next_slide(sd)
            elif sd["title"] == f"{self.c.get('lab_word', '实验')}总览" and any(k == "table" for k, _ in sd["items"]):
                self.lab_slide(sd)
            else:
                self.content_slide(sd)
            self.stamp(sd)
            if sd.get("goals"):
                self.goal_tag(sd["goals"])
                covered |= set(sd["goals"])
        if goals_n and covered:
            miss = [str(g) for g in range(1, goals_n + 1) if g not in covered]
            print("  目标对齐：" + ("全部学习目标都有对应的活动或练习" if not miss else
                  f"! 目标 {'、'.join(miss)} 还没有对应的活动或练习（在活动/练习页写 @目标 N）"))
        self.finish_page_numbers()
        return self.prs


def build(num):
    c = course()
    ch = chapter_by_num(num, c)
    src = SLIDES / f"ch{num:02d}.md"
    if not src.exists():
        print(f"没有 {src.relative_to(ROOT)}，先用正文自动生成底稿（课堂使用前请精简）")
        draft(num)
    meta, slides = parse_deck(src.read_text(encoding="utf-8"))
    deck = Deck(c, ch, meta)
    prs = deck.build(slides)
    out = BUILD / "课件" / f"第{num:02d}章 {safe_name(ch['title'])}.pptx"
    out.parent.mkdir(parents=True, exist_ok=True)
    prs.save(out)
    note = f"（缺少{'、'.join(sorted(deck.missing))}）" if deck.missing else ""
    print(f"已生成 {out.relative_to(ROOT)}，共 {deck.page} 页，建议讲课约 {deck.total:.0f} 分钟{note}")


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("draft", "build"):
        print(__doc__)
        sys.exit(1)
    nums = [ch["num"] for ch in course()["chapters"]] if sys.argv[2] == "all" else [int(sys.argv[2])]
    for n in nums:
        draft(n, "--force" in sys.argv) if sys.argv[1] == "draft" else build(n)
