"""Variant 9: software developers for mobile platforms."""
import re

DEVELOPER_ROLES = frozenset({"96", "104"})

MOBILE_TITLE = re.compile(
    r"android|mobile|\u043c\u043e\u0431\u0438\u043b\u044c\u043d|flutter|react[ -]?native|kotlin multiplatform"
    r"|(?<![a-z])(?:ios|swift|kmp)(?![a-z])",
    re.IGNORECASE,
)
EXCLUDED_TITLE = re.compile(
    r"\u0442\u0435\u0441\u0442\u0438\u0440|\u0430\u043d\u0430\u043b\u0438\u0442\u0438\u043a|analyst|\u0434\u0438\u0437\u0430\u0439\u043d|design|\u0430\u0432\u0442\u043e\u043c\u043e\u0431\u0438\u043b|\u043c\u0435\u043d\u0435\u0434\u0436\u0435\u0440|manager|\u0440\u0443\u043a\u043e\u0432\u043e\u0434\u0438\u0442\u0435\u043b\u044c \u043f\u0440\u043e\u0435\u043a\u0442|\u043f\u0440\u0435\u043f\u043e\u0434\u0430\u0432\u0430|sdet|in test"
    r"|(?<![a-z])qa(?![a-z])",
    re.IGNORECASE,
)


def is_target(vacancy: dict) -> bool:
    title = vacancy.get("name") or ""
    roles = {role["id"] for role in vacancy.get("professional_roles") or []}
    return (
        MOBILE_TITLE.search(title) is not None
        and EXCLUDED_TITLE.search(title) is None
        and not roles.isdisjoint(DEVELOPER_ROLES)
    )


def normalize_skills(skills: list[str] | None) -> list[str]:
    """Lower-cased, de-duplicated, sorted skills of one vacancy."""
    return sorted({s.strip().lower() for s in skills or [] if s.strip()})
