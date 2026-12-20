"""Сервис «модели» на правилах (регулярные выражения): грейд и формат работы по тексту вакансии.

Текст приводится к нижнему регистру; морфология учтена основами слов (джун\\w*, сеньор\\w*, удал[её]нн\\w*),
синонимы собраны в группы. Слово «lead» берётся только целиком (чтобы не ловить leadership).
"""
import re

# порядок важен только при совпадении позиций; грейд выбирается по самому раннему упоминанию
GRADE_PATTERNS = {
    'lead': r'\b(?:team|tech)[\s-]?lead\b|\blead\b|\bтимлид\w*|\bтех[\s-]?лид\w*|\bтим[\s-]?лид\w*|\bлидер\w*\s+команд\w*',
    'senior': r'\bsenior\b|\bсеньор\w*|\bсиньор\w*|\bсеньёр\w*|\bстарший\b',
    'middle': r'\bmiddle\b|\bmid\b|\bмиддл\w*|\bмидл\w*',
    'junior': r'\bjunior\b|\bjun\b|\bджуниор\w*|\bджун\b|\bджуна\b|\bстаж[её]р\w*|\bintern\b|\btrainee\b|\bначинающ\w*',
}
FORMAT_PATTERNS = {
    'гибрид': r'\bгибрид\w*|\bhybrid\b',
    'удалённо': r'\bудал[её]нн\w*|\bудал[её]нк\w*|\bremote\b|\bдистанционн\w*',
    'офис': r'\bофис\w*|\boffice\b|\bon-?site\b',
}
_G = {k: re.compile(v) for k, v in GRADE_PATTERNS.items()}
_F = {k: re.compile(v) for k, v in FORMAT_PATTERNS.items()}


def _first(patterns, text):
    """Грейд с самым ранним упоминанием в тексте (или None)."""
    best = None
    for label, rx in patterns.items():
        m = rx.search(text)
        if m and (best is None or m.start() < best[0]):
            best = (m.start(), label)
    return best[1] if best else None


def grade(name, description):
    """Сначала ищем в названии (оно точнее), потом в описании; нет слов о грейде - unknown."""
    return _first(_G, name.lower()) or _first(_G, description.lower()) or 'unknown'


def work_format(name, description):
    """гибрид, если есть слово «гибрид»; иначе удалённо, если есть слова об удалённой работе; иначе офис; иначе не указано."""
    text = (name + ' ' + description).lower()
    for label in ('гибрид', 'удалённо', 'офис'):
        if _F[label].search(text):
            return label
    return 'не указано'


def classify(name, description):
    return grade(name, description), work_format(name, description)
